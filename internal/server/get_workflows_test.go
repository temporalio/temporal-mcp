package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/fixture"
	"github.com/temporalio/temporal-mcp/internal/identity"
	"github.com/temporalio/temporal-mcp/internal/payload"
	mcptemporal "github.com/temporalio/temporal-mcp/internal/temporal"
)

func describeWithSearchAttributes(fields map[string]*commonpb.Payload) *workflowservice.DescribeWorkflowExecutionResponse {
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: fields},
		},
	}
}

func typedPayload(t *testing.T, value any, typ string) *commonpb.Payload {
	t.Helper()
	p, err := converter.GetDefaultDataConverter().ToPayload(value)
	if err != nil {
		t.Fatal(err)
	}
	if typ != "" {
		p.Metadata["type"] = []byte(typ)
	}
	return p
}

func TestDescribedRunDecodesSearchAttributesByType(t *testing.T) {
	tests := []struct {
		typ   string
		value any
		want  string
	}{
		{"", "untyped", `"untyped"`},
		{"Unknown", 7, `7`},
		{"Int", []int64{5}, `5`},
		{"Keyword", []string{"a", "b"}, `["a","b"]`},
		{"Int", []int64{}, `null`},
		{"Keyword", nil, `null`},
	}
	fields := map[string]*commonpb.Payload{}
	for i, tt := range tests {
		fields["attr"+strconv.Itoa(i)] = typedPayload(t, tt.value, tt.typ)
	}
	run, err := describedRun(describeWithSearchAttributes(fields), new(payload.Renderer).Batch("t"))
	if err != nil {
		t.Fatal(err)
	}
	for i, tt := range tests {
		got, err := json.Marshal(run.SearchAttributes["attr"+strconv.Itoa(i)])
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != tt.want {
			t.Errorf("type %q value %v: search attribute = %s, want %s", tt.typ, tt.value, got, tt.want)
		}
	}
}

func TestDescribedRunRejectsUndecodableSearchAttribute(t *testing.T) {
	p := typedPayload(t, "not a number", "Int")
	_, err := describedRun(describeWithSearchAttributes(map[string]*commonpb.Payload{"Count": p}), new(payload.Renderer).Batch("t"))
	var got *toolError
	if !errors.As(err, &got) || got.Code != "temporal_unavailable" {
		t.Errorf("err = %v, want a temporal_unavailable tool error", err)
	}
}

func TestReadsShareTheServersSeatsAndFailWithTheFirstErrorInOrder(t *testing.T) {
	ln := listen(t)
	cfg := &config.Config{Targets: []config.Target{
		{Name: "fake", Description: "x", Address: ln.Addr().String(), Namespace: "default"},
		{Name: "other", Description: "x", Address: ln.Addr().String(), Namespace: "default"},
	}}
	clients, err := mcptemporal.NewClients(cfg, "http", "test", "0", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	var records bytes.Buffer
	session := serveTools(t, cfg, clients, &records)
	var arrived atomic.Int32
	full, cancelled, saturated := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	serve(t, ln, fakeWorkflowService{}, grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		// The first maxConcurrentCalls calls are the first tool call's, and the next maxConcurrentCalls fill the seats again.
		switch arrived.Add(1) {
		case maxConcurrentCalls:
			close(full)
		case 2 * maxConcurrentCalls:
			serverSeats.mu.Lock()
			if serverSeats.used != maxConcurrentCalls {
				t.Errorf("%d calls at once hold %d seats, want every seat", maxConcurrentCalls, serverSeats.used)
			}
			serverSeats.mu.Unlock()
			close(saturated)
		}
		r, _ := req.(*workflowservice.DescribeWorkflowExecutionRequest)
		switch id := r.GetExecution().GetWorkflowId(); id {
		case "slow":
			select {
			case <-cancelled:
			case <-ctx.Done():
			}
			return nil, errors.New(id)
		case "fails":
			select {
			case <-full:
			case <-ctx.Done():
			}
			return nil, errors.New(id)
		case "hangs":
			<-ctx.Done()
			once.Do(func() { close(cancelled) })
			return nil, ctx.Err()
		}
		select {
		case <-saturated:
		case <-ctx.Done():
		}
		return handler(ctx, req)
	}))
	workflows := []any{map[string]any{"workflow_id": "slow"}, map[string]any{"workflow_id": "fails"}}
	for range maxConcurrentCalls - 2 {
		workflows = append(workflows, map[string]any{"workflow_id": "hangs"})
	}
	res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "get_workflows", Arguments: map[string]any{"target": "fake", "workflows": workflows}})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := errorContent(t, res), map[string]any{"code": "temporal_unavailable", "message": "workflows[0]: slow", "retryable": false}; !reflect.DeepEqual(got, want) {
		t.Errorf("error = %#v, want %#v", got, want)
	}
	var rec map[string]any
	if err := json.Unmarshal(records.Bytes(), &rec); err != nil || rec["temporal_calls"] != float64(maxConcurrentCalls) {
		t.Errorf("audit record %s, want temporal_calls %d", records.Bytes(), maxConcurrentCalls)
	}

	// Two tools on two targets, each reading fewer items than the server has seats, fill them together.
	var wg sync.WaitGroup
	for _, call := range []*mcp.CallToolParams{
		{Name: "get_workflows", Arguments: map[string]any{"target": "fake", "workflows": slices.Repeat([]any{map[string]any{"workflow_id": "w"}}, maxListItems/2)}},
		{Name: "get_task_queues", Arguments: map[string]any{"target": "other", "task_queues": slices.Repeat([]any{"q"}, maxListItems/2)}},
	} {
		wg.Go(func() { session.CallTool(t.Context(), call) })
	}
	wg.Wait()
	select {
	case <-saturated:
	default:
		t.Errorf("get_workflows and get_task_queues never had %d reads at once", maxConcurrentCalls)
	}
}

func TestSeatsGoFirstToTheWaitingCallerThatHoldsTheFewest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s seats
		caller := func(sub string) context.Context {
			return identity.WithCaller(t.Context(), &identity.Caller{Issuer: "https://idp.example", Subject: sub})
		}
		alice, bob := caller("alice"), caller("bob")
		var releases []func()
		for range maxConcurrentCalls {
			release, _ := s.take(alice)
			releases = append(releases, release)
		}
		taking := func(ctx context.Context) chan error {
			taken := make(chan error, 1)
			go func() {
				_, err := s.take(ctx)
				taken <- err
			}()
			synctest.Wait()
			return taken
		}
		cancelled, cancel := context.WithCancel(alice)
		alice1, alice2, bob1 := taking(cancelled), taking(alice), taking(bob)
		if len(alice1)+len(alice2)+len(bob1) != 0 {
			t.Fatalf("a call took a seat beyond the %d taken", maxConcurrentCalls)
		}
		releases[0]()
		synctest.Wait()
		if len(alice1)+len(alice2) != 0 || len(bob1) != 1 || <-bob1 != nil {
			t.Errorf("a freed seat went to alice's waiting calls, want bob's")
		}
		cancel()
		synctest.Wait()
		releases[1]()
		synctest.Wait()
		if len(alice1) != 1 || <-alice1 == nil || len(alice2) != 1 || <-alice2 != nil {
			t.Errorf("a freed seat went to alice's cancelled call, want her next")
		}
		late, cancelLate := context.WithCancel(alice)
		alice3, alice4 := taking(late), taking(alice)
		cancelLate()
		releases[2]()
		synctest.Wait()
		if len(alice3) != 1 || <-alice3 == nil || len(alice4) != 1 || <-alice4 != nil {
			t.Errorf("a seat freed as alice's call was cancelled went to that call, want her next")
		}
	})
}

func TestToFailureEncodedAttributesAndLastHeartbeatDetails(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	encoded, err := dc.ToPayload("secret")
	if err != nil {
		t.Fatal(err)
	}
	heartbeat, err := dc.ToPayloads("beat")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Targets: []config.Target{{Name: "t", PayloadHandling: config.PayloadPassthrough}}}
	payloads := newRenderer(t, cfg, slog.New(slog.DiscardHandler))
	beat := `[{"handling":"passthrough","value":"beat"}]`

	// want is [message, stack_trace, encoded_attributes, last_heartbeat_details].
	tests := []struct {
		name string
		in   *failurepb.Failure
		want string
	}{
		{
			name: "encoded attributes",
			in: &failurepb.Failure{
				Message:           "secret message",
				StackTrace:        "secret stack trace",
				EncodedAttributes: encoded,
				FailureInfo:       &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "T"}},
			},
			want: `["Encoded failure","",{"handling":"passthrough","value":"secret"},[]]`,
		},
		{
			name: "timeout",
			in: &failurepb.Failure{
				FailureInfo: &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{LastHeartbeatDetails: heartbeat}},
			},
			want: `["","",null,` + beat + `]`,
		},
		{
			name: "reset workflow",
			in: &failurepb.Failure{
				FailureInfo: &failurepb.Failure_ResetWorkflowFailureInfo{ResetWorkflowFailureInfo: &failurepb.ResetWorkflowFailureInfo{LastHeartbeatDetails: heartbeat}},
			},
			want: `["","",null,` + beat + `]`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			batch := payloads.Batch("t")
			got := toFailure(tt.in, batch)
			if err := batch.Render(t.Context()); err != nil {
				t.Fatal(err)
			}
			if b, err := json.Marshal([]any{got.Message, got.StackTrace, got.EncodedAttributes, got.LastHeartbeatDetails}); err != nil || string(b) != tt.want {
				t.Errorf("[message, stack_trace, encoded_attributes, last_heartbeat_details] = %s (%v), want %s", b, err, tt.want)
			}
		})
	}
}

func TestToFailureFailureInfo(t *testing.T) {
	infos := []string{"application", "timeout", "canceled", "terminated", "server", "activity", "child_workflow_execution", "nexus_operation", "nexus_handler"}
	tests := []struct {
		in               *failurepb.Failure
		kind, info, want string
	}{
		{
			in: &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
				Type: "PaymentDeclined", NonRetryable: true, NextRetryDelay: durationpb.New(1500 * time.Millisecond), Category: enumspb.APPLICATION_ERROR_CATEGORY_BENIGN,
			}}},
			kind: "ApplicationFailure", info: "application",
			want: `{"type":"PaymentDeclined","non_retryable":true,"next_retry_delay":"1.5s","category":"Benign"}`,
		},
		{
			in:   &failurepb.Failure{FailureInfo: &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{TimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE}}},
			kind: "TimeoutFailure", info: "timeout",
			want: `{"timeout_type":"StartToClose"}`,
		},
		{
			in:   &failurepb.Failure{FailureInfo: &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{Identity: "operator"}}},
			kind: "CanceledFailure", info: "canceled",
			want: `{"identity":"operator"}`,
		},
		{
			in:   &failurepb.Failure{FailureInfo: &failurepb.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failurepb.TerminatedFailureInfo{Identity: "operator"}}},
			kind: "TerminatedFailure", info: "terminated",
			want: `{"identity":"operator"}`,
		},
		{
			in:   &failurepb.Failure{FailureInfo: &failurepb.Failure_ServerFailureInfo{ServerFailureInfo: &failurepb.ServerFailureInfo{NonRetryable: true}}},
			kind: "ServerFailure", info: "server",
			want: `{"non_retryable":true}`,
		},
		{
			in: &failurepb.Failure{FailureInfo: &failurepb.Failure_ActivityFailureInfo{ActivityFailureInfo: &failurepb.ActivityFailureInfo{
				ScheduledEventId: 17, StartedEventId: 18, Identity: "worker-1", ActivityType: &commonpb.ActivityType{Name: "Ship"}, ActivityId: "17", RetryState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
			}}},
			kind: "ActivityFailure", info: "activity",
			want: `{"scheduled_event_id":17,"started_event_id":18,"identity":"worker-1","activity_type":{"name":"Ship"},"activity_id":"17","retry_state":"MaximumAttemptsReached"}`,
		},
		{
			in: &failurepb.Failure{FailureInfo: &failurepb.Failure_ChildWorkflowExecutionFailureInfo{ChildWorkflowExecutionFailureInfo: &failurepb.ChildWorkflowExecutionFailureInfo{
				Namespace: "orders", WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "ship-1", RunId: "run-1"}, WorkflowType: &commonpb.WorkflowType{Name: "ShipWorkflow"},
				InitiatedEventId: 5, StartedEventId: 6, RetryState: enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE,
			}}},
			kind: "ChildWorkflowExecutionFailure", info: "child_workflow_execution",
			want: `{"namespace":"orders","workflow_execution":{"workflow_id":"ship-1","run_id":"run-1"},"workflow_type":{"name":"ShipWorkflow"},"initiated_event_id":5,"started_event_id":6,"retry_state":"NonRetryableFailure"}`,
		},
		{
			in: &failurepb.Failure{FailureInfo: &failurepb.Failure_NexusOperationExecutionFailureInfo{NexusOperationExecutionFailureInfo: &failurepb.NexusOperationFailureInfo{
				ScheduledEventId: 9, Endpoint: "billing", Service: "Billing", Operation: "charge", OperationToken: "token-1",
			}}},
			kind: "NexusOperationFailure", info: "nexus_operation",
			want: `{"scheduled_event_id":9,"endpoint":"billing","service":"Billing","operation":"charge","operation_token":"token-1"}`,
		},
		{
			in: &failurepb.Failure{FailureInfo: &failurepb.Failure_NexusHandlerFailureInfo{NexusHandlerFailureInfo: &failurepb.NexusHandlerFailureInfo{
				Type: "INTERNAL", RetryBehavior: enumspb.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE,
			}}},
			kind: "NexusHandlerFailure", info: "nexus_handler",
			want: `{"type":"INTERNAL","retry_behavior":"NonRetryable"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.kind, func(t *testing.T) {
			b, err := json.Marshal(toFailure(tt.in, new(payload.Renderer).Batch("t")))
			if err != nil {
				t.Fatal(err)
			}
			var got map[string]json.RawMessage
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatal(err)
			}
			if string(got["kind"]) != strconv.Quote(tt.kind) {
				t.Errorf("kind = %s, want %q", got["kind"], tt.kind)
			}
			for _, info := range infos {
				want := "null"
				if info == tt.info {
					want = tt.want
				}
				if raw, ok := got[info]; !ok {
					t.Errorf("%s is missing, want %s", info, want)
				} else if string(raw) != want {
					t.Errorf("%s = %s, want %s", info, raw, want)
				}
			}
		})
	}
}

func TestToFailureGivesEveryFailureInfoField(t *testing.T) {
	objects := map[string]string{
		"application_failure_info":               "application",
		"timeout_failure_info":                   "timeout",
		"canceled_failure_info":                  "canceled",
		"terminated_failure_info":                "terminated",
		"server_failure_info":                    "server",
		"activity_failure_info":                  "activity",
		"child_workflow_execution_failure_info":  "child_workflow_execution",
		"nexus_operation_execution_failure_info": "nexus_operation",
		"nexus_handler_failure_info":             "nexus_handler",
	}
	// Payloads are given at the top level of the failure, and the deprecated operation_id is left out.
	elsewhere := map[string]bool{
		"temporal.api.failure.v1.ApplicationFailureInfo.details":                  true,
		"temporal.api.failure.v1.CanceledFailureInfo.details":                     true,
		"temporal.api.failure.v1.TimeoutFailureInfo.last_heartbeat_details":       true,
		"temporal.api.failure.v1.ResetWorkflowFailureInfo.last_heartbeat_details": true,
		"temporal.api.failure.v1.NexusOperationFailureInfo.operation_id":          true,
	}
	variants := (&failurepb.Failure{}).ProtoReflect().Descriptor().Oneofs().ByName("failure_info").Fields()
	for i := range variants.Len() {
		variant := variants.Get(i)
		want := []string{}
		for j := range variant.Message().Fields().Len() {
			if fd := variant.Message().Fields().Get(j); !elsewhere[string(fd.FullName())] {
				want = append(want, string(fd.Name()))
			}
		}
		slices.Sort(want)
		key, ok := objects[string(variant.Name())]
		if !ok {
			if len(want) > 0 {
				t.Errorf("failure_info variant %s has fields %v but no failure object; add one to toFailure and to this test's objects map", variant.Name(), want)
			}
			continue
		}
		f := &failurepb.Failure{}
		m := f.ProtoReflect()
		m.Set(variant, m.NewField(variant))
		b, err := json.Marshal(toFailure(f, new(payload.Renderer).Batch("t")))
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		object, _ := got[key].(map[string]any)
		if keys := slices.Sorted(maps.Keys(object)); !slices.Equal(keys, want) {
			t.Errorf("toFailure gives %s the object %s with keys %v, want its fields %v", variant.Name(), key, keys, want)
		}
	}
}

func continueOnce(ctx workflow.Context, continued bool) (bool, error) {
	if !continued {
		return false, workflow.NewContinueAsNewError(ctx, continueOnce, true)
	}
	return true, nil
}

func failFirstAttempt(ctx workflow.Context) error {
	if workflow.GetInfo(ctx).Attempt == 1 {
		return errors.New("first attempt")
	}
	return nil
}

func waitForSignal(ctx workflow.Context) error {
	if err := workflow.SetQueryHandler(ctx, "greeting", func(greeting, name string) (string, error) {
		if name == "" {
			return "", temporal.NewApplicationError("greeting needs a name", "MissingName")
		}
		return greeting + ", " + name, nil
	}); err != nil {
		return err
	}
	workflow.GetSignalChannel(ctx, "release").Receive(ctx, nil)
	return nil
}

func parentOfWaiting(ctx workflow.Context) error {
	return workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: "order-child"}), waitForSignal).Get(ctx, nil)
}

func heartbeatThenWait(ctx context.Context) error {
	activity.RecordHeartbeat(ctx, "progress-42")
	<-ctx.Done()
	return ctx.Err()
}

func runHeartbeating(ctx workflow.Context) error {
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Hour}), heartbeatThenWait).Get(ctx, nil)
}

func rejectWithDetails(workflow.Context) error {
	return temporal.NewApplicationError("order rejected", "OrderRejected", "detail-1")
}

func rejectEntry(context.Context) error {
	return temporal.NewNonRetryableApplicationError("entry rejected", "EntryRejected", nil, "secret-detail")
}

func acceptEntry(context.Context) (string, error) {
	return "secret-result", nil
}

func rejectRequest(ctx workflow.Context, input string) (string, error) {
	if input == "late" {
		workflow.GetSignalChannel(ctx, "release").Receive(ctx, nil)
	}
	return "", temporal.NewApplicationError("request rejected", "RequestRejected")
}

var rejectOperation = temporalnexus.NewWorkflowRunOperation("reject", rejectRequest, func(_ context.Context, input string, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
	return client.StartWorkflowOptions{ID: "summarized-rejected-" + input}, nil
})

func summarized(ctx workflow.Context) error {
	denied := 0
	if err := workflow.SetUpdateHandler(ctx, "approve", func(ctx workflow.Context, ok bool) error {
		if ok {
			return nil
		}
		if denied++; denied == 1 {
			_ = workflow.Await(ctx, func() bool { return denied > 1 })
		}
		return errors.New("not approved")
	}); err != nil {
		return err
	}
	_ = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}), rejectEntry).Get(ctx, nil)
	_ = workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: "summarized-child"}), rejectWithDetails).Get(ctx, nil)
	nexusClient := workflow.NewNexusClient("summarized", "summarized")
	late := nexusClient.ExecuteOperation(ctx, rejectOperation, "late", workflow.NexusOperationOptions{})
	_ = late.GetNexusOperationExecution().Get(ctx, nil)
	_ = nexusClient.ExecuteOperation(ctx, rejectOperation, "early", workflow.NexusOperationOptions{}).Get(ctx, nil)
	_ = workflow.SignalExternalWorkflow(ctx, "summarized-rejected-late", "", "release", nil).Get(ctx, nil)
	_ = late.Get(ctx, nil)
	waiter := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: "summarized-waiter"}), waitForSignal)
	_ = waiter.SignalChildWorkflow(ctx, "release", nil).Get(ctx, nil)
	_ = workflow.SignalExternalWorkflow(ctx, "summarized-missing", "", "ping", nil).Get(ctx, nil)
	_ = waiter.Get(ctx, nil)
	local := workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{StartToCloseTimeout: time.Minute})
	_ = workflow.ExecuteLocalActivity(local, rejectEntry).Get(ctx, nil)
	_ = workflow.ExecuteLocalActivity(local, acceptEntry).Get(ctx, nil)
	return workflow.Sleep(ctx, time.Hour)
}

func cancelHeartbeating(ctx workflow.Context) error {
	activityCtx, cancel := workflow.WithCancel(ctx)
	heartbeating := workflow.ExecuteActivity(workflow.WithActivityOptions(activityCtx, workflow.ActivityOptions{StartToCloseTimeout: time.Hour}), heartbeatThenWait)
	workflow.GetSignalChannel(ctx, "cancel").Receive(ctx, nil)
	cancel()
	_ = heartbeating.Get(ctx, nil)
	return nil
}

// handlerNamespace is the namespace of the workflow that greetOperation starts, apart from the caller's.
const handlerNamespace = "nexus-handler"

func greet(_ workflow.Context, name string) (string, error) {
	return "hello " + name, nil
}

var greetOperation = temporalnexus.NewWorkflowRunOperation("greet", greet, func(_ context.Context, name string, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
	return client.StartWorkflowOptions{ID: "greet-" + name}, nil
})

func callGreet(ctx workflow.Context, name string) (string, error) {
	var greeting string
	err := workflow.NewNexusClient("greeter", "greeter").ExecuteOperation(ctx, greetOperation, name, workflow.NexusOperationOptions{}).Get(ctx, &greeting)
	return greeting, err
}

func waitUntil(ctx context.Context, t *testing.T, what string, done func() bool) {
	t.Helper()
	for !done() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitForDescribe(ctx context.Context, t *testing.T, c client.Client, workflowID, what string, done func(*workflowservice.DescribeWorkflowExecutionResponse) bool) *workflowservice.DescribeWorkflowExecutionResponse {
	t.Helper()
	var desc *workflowservice.DescribeWorkflowExecutionResponse
	waitUntil(ctx, t, what, func() bool {
		var err error
		if desc, err = c.DescribeWorkflowExecution(ctx, workflowID, ""); err != nil {
			t.Fatal(err)
		}
		return done(desc)
	})
	return desc
}

func decoded(value any) map[string]any {
	return map[string]any{"handling": "decoded", "value": value}
}

func TestToolsOnDevServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	zlib := converter.NewZlibCodec(converter.ZlibCodecOptions{AlwaysEncode: true})
	codecHandler := converter.NewPayloadCodecHTTPHandler(zlib)
	codecServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redact" {
			// As a redaction server, it replaces payloads alternately with JSON that has no message and with empty payloads.
			var in commonpb.Payloads
			if body, err := io.ReadAll(r.Body); err != nil || protojson.Unmarshal(body, &in) != nil {
				http.Error(w, "not payloads", http.StatusBadRequest)
				return
			}
			out := &commonpb.Payloads{}
			for i := range in.GetPayloads() {
				p := &commonpb.Payload{}
				if i%2 == 0 {
					p = &commonpb.Payload{Metadata: map[string][]byte{converter.MetadataEncoding: []byte(converter.MetadataEncodingJSON)}, Data: []byte(`{}`)}
				}
				out.Payloads = append(out.Payloads, p)
			}
			b, _ := protojson.Marshal(out)
			w.Write(b)
			return
		}
		if r.Header.Get("Authorization") != "Bearer codec-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		codecHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(codecServer.Close)
	codecAuthorization := filepath.Join(t.TempDir(), "codec-authorization")
	if err := os.WriteFile(codecAuthorization, []byte("Bearer codec-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	encoded := &client.Options{Identity: "test-client", DataConverter: converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), zlib)}
	// encode returns value as the test's clients and workers store it.
	encode := func(t *testing.T, value any) *commonpb.Payload {
		t.Helper()
		p, err := encoded.DataConverter.ToPayload(value)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	stored := func(t *testing.T, value any) map[string]any {
		return map[string]any{"handling": "passthrough", "encoding": "binary/zlib", "data": base64.StdEncoding.EncodeToString(encode(t, value).GetData())}
	}
	omitted := func(t *testing.T, reason, why string, value any) map[string]any {
		f := map[string]any{"handling": "omitted", "reason": reason, "encoding": "binary/zlib", "size_bytes": float64(len(encode(t, value).GetData()))}
		if why != "" {
			f["error"] = why
		}
		return f
	}
	const unredacted = "could not connect to the redaction server: connection refused"
	dev, err := fixture.StartDevServer(ctx, testsuite.DevServerOptions{ClientOptions: encoded, ExtraArgs: []string{
		"--search-attribute", "OrderId=Keyword",
		"--search-attribute", "SaInt=Int",
		"--search-attribute", "SaDouble=Double",
		"--search-attribute", "SaBool=Bool",
		"--search-attribute", "SaKeyword=Keyword",
		"--search-attribute", "SaText=Text",
		"--search-attribute", "SaDatetime=Datetime",
		"--search-attribute", "SaKeywordList=KeywordList",
		"--search-attribute", "Domain=Keyword",
		"--namespace", handlerNamespace,
		// Small history pages let a filtered get_workflow_history read reach its page limit on a short history.
		"--dynamic-config-value", "frontend.historyMaxPageSize=5",
		// Without this, the server can hand a workflow task to a long poll that a stopped worker has already abandoned.
		"--dynamic-config-value", "frontend.enableCancelWorkerPollsOnShutdown=true",
		"--dynamic-config-value", "frontend.WorkflowPauseEnabled=true",
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dev.Stop() })
	c := dev.Client()

	w := fixture.NewWorker(c)
	w.RegisterWorkflow(continueOnce)
	w.RegisterWorkflow(failFirstAttempt)
	w.RegisterWorkflow(waitForSignal)
	w.RegisterWorkflow(parentOfWaiting)
	w.RegisterWorkflow(runHeartbeating)
	w.RegisterWorkflow(rejectWithDetails)
	w.RegisterActivity(heartbeatThenWait)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)

	ec, err := client.NewClientFromExisting(c, client.Options{DataConverter: encoded.DataConverter, FailureConverter: temporal.NewDefaultFailureConverter(temporal.DefaultFailureConverterOptions{DataConverter: encoded.DataConverter, EncodeCommonAttributes: true})})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ec.Close)
	service := nexus.NewService("summarized")
	if err := service.Register(rejectOperation); err != nil {
		t.Fatal(err)
	}
	sw := worker.New(ec, "summarized", worker.Options{})
	sw.RegisterWorkflow(summarized)
	sw.RegisterWorkflow(rejectWithDetails)
	sw.RegisterWorkflow(rejectRequest)
	sw.RegisterWorkflow(waitForSignal)
	sw.RegisterWorkflow(cancelHeartbeating)
	sw.RegisterActivity(rejectEntry)
	sw.RegisterActivity(heartbeatThenWait)
	sw.RegisterNexusService(service)
	if err := sw.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sw.Stop)

	failed, err := fixture.StartFailedOrder(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := failed.Get(ctx, nil); err == nil {
		t.Fatal("order-88231 completed, want it to fail")
	}

	start := func(id string, memo map[string]any, wf any, args ...any) client.WorkflowRun {
		t.Helper()
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: fixture.TaskQueue, Memo: memo}, wf, args...)
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	completed := start("order-completed", map[string]any{"note": "gift"}, fixture.OrderWorkflow, fixture.OrderInput{OrderID: "1"})
	if err := completed.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	savedAt := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	typed, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        "order-typed",
		TaskQueue: fixture.TaskQueue,
		TypedSearchAttributes: temporal.NewSearchAttributes(
			temporal.NewSearchAttributeKeyInt64("SaInt").ValueSet(9007199254740993),
			temporal.NewSearchAttributeKeyFloat64("SaDouble").ValueSet(1.5),
			temporal.NewSearchAttributeKeyBool("SaBool").ValueSet(true),
			temporal.NewSearchAttributeKeyKeyword("SaKeyword").ValueSet("k"),
			temporal.NewSearchAttributeKeyString("SaText").ValueSet("some text"),
			temporal.NewSearchAttributeKeyTime("SaDatetime").ValueSet(savedAt),
			temporal.NewSearchAttributeKeyKeywordList("SaKeywordList").ValueSet([]string{"a", "b"}),
		),
	}, fixture.OrderWorkflow, fixture.OrderInput{OrderID: "3"})
	if err != nil {
		t.Fatal(err)
	}
	if err := typed.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	firstRunID := start("continue-once", nil, continueOnce, false).GetRunID()
	if err := c.GetWorkflow(ctx, "continue-once", "").Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	latest, err := c.DescribeWorkflowExecution(ctx, "continue-once", "")
	if err != nil {
		t.Fatal(err)
	}
	latestRunID := latest.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	stuck := fixture.OrderInput{OrderID: "2", CatalogShouldFail: true, RetryIntervalSeconds: 3600}
	running := start("order-running", nil, fixture.OrderWorkflow, stuck)
	terminated := start("order-terminated", nil, fixture.OrderWorkflow, stuck)
	if err := c.TerminateWorkflow(ctx, "order-terminated", "", "stopped by test"); err != nil {
		t.Fatal(err)
	}
	canceled := start("order-canceled", nil, fixture.OrderWorkflow, stuck)
	if err := c.CancelWorkflow(ctx, "order-canceled", ""); err != nil {
		t.Fatal(err)
	}
	for _, run := range []client.WorkflowRun{terminated, canceled} {
		if err := run.Get(ctx, nil); err == nil {
			t.Fatalf("%s completed, want it to close unsuccessfully", run.GetID())
		}
	}
	waitForDescribe(ctx, t, c, "order-running", "the second catalog attempt to be scheduled", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
		pa := desc.GetPendingActivities()
		return len(pa) == 1 && pa[0].GetAttempt() == 2
	})
	parent := start("order-parent", nil, parentOfWaiting)
	child := waitForDescribe(ctx, t, c, "order-parent", "the child workflow to start", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
		pc := desc.GetPendingChildren()
		return len(pc) == 1 && pc[0].GetRunId() != ""
	}).GetPendingChildren()[0]
	heartbeating := start("order-heartbeating", nil, runHeartbeating)
	waitForDescribe(ctx, t, c, "order-heartbeating", "the activity heartbeat to be recorded", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
		pa := desc.GetPendingActivities()
		return len(pa) == 1 && len(pa[0].GetHeartbeatDetails().GetPayloads()) > 0
	})
	unpolled, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-unpolled", TaskQueue: "unpolled"}, fixture.OrderWorkflow, fixture.OrderInput{OrderID: "4"})
	if err != nil {
		t.Fatal(err)
	}
	delayed, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-delayed", TaskQueue: fixture.TaskQueue, StartDelay: time.Hour}, fixture.OrderWorkflow, fixture.OrderInput{OrderID: "5"})
	if err != nil {
		t.Fatal(err)
	}
	rejected := start("order-rejected", nil, rejectWithDetails)
	if err := rejected.Get(ctx, nil); err == nil {
		t.Fatal("order-rejected completed, want it to fail")
	}

	pages := []string{"page-1", "page-2", "page-3", "page-4", "page-5"}
	for _, id := range pages {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:                    id,
			TaskQueue:             fixture.TaskQueue,
			TypedSearchAttributes: temporal.NewSearchAttributes(temporal.NewSearchAttributeKeyKeyword("OrderId").ValueSet(id)),
		}, fixture.OrderWorkflow, fixture.OrderInput{OrderID: id})
		if err != nil {
			t.Fatal(err)
		}
		if err := run.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	const pagesQuery = "OrderId IN ('page-1', 'page-2', 'page-3', 'page-4', 'page-5') AND ExecutionStatus = 'Completed'"
	for {
		n, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Query: pagesQuery})
		if err != nil {
			t.Fatal(err)
		}
		if n.GetCount() == int64(len(pages)) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for Visibility to show the page workflows")
		case <-time.After(100 * time.Millisecond):
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	unreachable := ln.Addr().String()
	ln.Close()

	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(configPath, []byte(fmt.Sprintf("listen: 127.0.0.1:0\nallow_writes: true\n"+
		"codecs:\n"+
		"  test: {endpoint: %[1]q, authorization_header: {file: %[2]q}}\n"+
		"  unauthorized: {endpoint: %[1]q}\n"+
		"targets:\n"+
		"  - {name: dev, aliases: [local], description: x, address: %[3]q, namespace: default, payload_handling: decode, codec: test}\n"+
		"  - {name: dev-passthrough, description: x, address: %[3]q, namespace: default, payload_handling: passthrough, codec: test, workflows: [{type: OrderWorkflow, task_queue: %[6]s}]}\n"+
		"  - name: dev-omit\n"+
		"    description: x\n"+
		"    address: %[3]q\n"+
		"    namespace: default\n"+
		"    workflows:\n"+
		"      - {type: OrderWorkflow, task_queue: start-unpolled, description: Authorizes payment for an order., input_schema: [{type: object, required: [order_id], properties: {order_id: {type: string}}}, {}]}\n"+
		"      - {type: waitForSignal, task_queue: %[6]s}\n"+
		"  - {name: dev-unauthorized, description: x, address: %[3]q, namespace: default, payload_handling: decode, codec: unauthorized, workflows: [{type: OrderWorkflow, task_queue: %[6]s}]}\n"+
		"  - {name: dev-unredacted, description: x, address: %[3]q, namespace: default, payload_handling: passthrough, payload_redaction_server: http://%[4]s/redact}\n"+
		"  - {name: dev-redacted, description: x, address: %[3]q, namespace: default, payload_handling: decode, codec: test, payload_redaction_server: \"%[1]s/redact\"}\n"+
		"  - {name: down, description: x, address: %[4]q, namespace: default}\n"+
		"  - {name: misconfigured, description: x, address: %[3]q, namespace: nosuchns}\n"+
		"  - {name: dev-handler, description: x, address: %[3]q, namespace: %[5]s}\n", codecServer.URL, codecAuthorization, dev.FrontendHostPort(), unreachable, handlerNamespace, fixture.TaskQueue)), 0o600); err != nil {
		t.Fatal(err)
	}
	addresses := []string{dev.FrontendHostPort(), unreachable, strings.TrimPrefix(codecServer.URL, "http://")}
	var records bytes.Buffer
	session := connect(t, configPath, io.MultiWriter(t.Output(), &records))
	validateOutput := outputValidator(t, session)
	temporalCalls := func(t *testing.T) float64 {
		t.Helper()
		var rec map[string]any
		if err := json.Unmarshal(records.Bytes(), &rec); err != nil {
			t.Fatal(err)
		}
		return rec["temporal_calls"].(float64)
	}

	t.Run("check_connection", func(t *testing.T) {
		tests := []struct {
			target string
			want   map[string]any
		}{
			{
				target: "LOCAL",
				want: map[string]any{
					"target": "dev",
					"result": map[string]any{"stages": []any{
						map[string]any{"name": "server", "status": "ok", "reason": nil},
						map[string]any{"name": "namespace", "status": "ok", "reason": nil},
						map[string]any{"name": "codec", "status": "ok", "reason": nil},
						map[string]any{"name": "redaction", "status": "skipped", "reason": "not run because the target has no redaction server"},
					}},
					"complete":  true,
					"next_call": nil,
				},
			},
			{
				target: "dev-passthrough",
				want: map[string]any{
					"target": "dev-passthrough",
					"result": map[string]any{"stages": []any{
						map[string]any{"name": "server", "status": "ok", "reason": nil},
						map[string]any{"name": "namespace", "status": "ok", "reason": nil},
						map[string]any{"name": "codec", "status": "ok", "reason": nil},
						map[string]any{"name": "redaction", "status": "skipped", "reason": "not run because the target has no redaction server"},
					}},
					"complete":  true,
					"next_call": nil,
				},
			},
			{
				target: "down",
				want: map[string]any{
					"target": "down",
					"result": map[string]any{"stages": []any{
						map[string]any{"name": "server", "status": "failed", "reason": "Unavailable: could not connect to the Temporal server"},
						map[string]any{"name": "namespace", "status": "skipped", "reason": "not run because the server stage failed"},
						map[string]any{"name": "codec", "status": "skipped", "reason": "not run because the target has no codec"},
						map[string]any{"name": "redaction", "status": "skipped", "reason": "not run because the target has no redaction server"},
					}},
					"complete":  true,
					"next_call": nil,
				},
			},
			{
				target: "misconfigured",
				want: map[string]any{
					"target": "misconfigured",
					"result": map[string]any{"stages": []any{
						map[string]any{"name": "server", "status": "ok", "reason": nil},
						map[string]any{"name": "namespace", "status": "failed", "reason": "NotFound: Namespace nosuchns is not found."},
						map[string]any{"name": "codec", "status": "skipped", "reason": "not run because the target has no codec"},
						map[string]any{"name": "redaction", "status": "skipped", "reason": "not run because the target has no redaction server"},
					}},
					"complete":  true,
					"next_call": nil,
				},
			},
		}
		for _, tt := range tests {
			t.Run(tt.target, func(t *testing.T) {
				res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "check_connection", Arguments: map[string]any{"target": tt.target}})
				if err != nil {
					t.Fatal(err)
				}
				if res.IsError {
					t.Fatalf("tool returned an error: %+v", res.Content)
				}
				validateOutput(t, "check_connection", res)
				text := res.Content[0].(*mcp.TextContent).Text
				for _, addr := range addresses {
					if strings.Contains(text, addr) {
						t.Errorf("result %s contains the address %s", text, addr)
					}
				}
				got := res.StructuredContent.(map[string]any)
				for _, s := range got["result"].(map[string]any)["stages"].([]any) {
					stage := s.(map[string]any)
					latency, ran := stage["latency_ms"].(float64)
					if wantRan := stage["status"] != "skipped"; ran != wantRan || latency < 0 {
						t.Errorf("stage %v latency_ms = %v", stage["name"], stage["latency_ms"])
					}
					delete(stage, "latency_ms")
				}
				if !reflect.DeepEqual(got, tt.want) {
					t.Errorf("structuredContent = %#v\nwant %#v", got, tt.want)
				}
			})
		}
	})

	t.Run("get_workflows", func(t *testing.T) {
		callGetWorkflows := func(t *testing.T, args any) *mcp.CallToolResult {
			t.Helper()
			res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "get_workflows", Arguments: args})
			if err != nil {
				t.Fatal(err)
			}
			text := res.Content[0].(*mcp.TextContent).Text
			for _, addr := range addresses {
				if strings.Contains(text, addr) {
					t.Errorf("result %s contains the address %s", text, addr)
				}
			}
			return res
		}
		getWorkflows := func(t *testing.T, target string, workflows ...map[string]any) []map[string]any {
			t.Helper()
			res := callGetWorkflows(t, map[string]any{"target": target, "workflows": workflows})
			if res.IsError {
				t.Fatalf("tool returned an error: %s", res.Content[0].(*mcp.TextContent).Text)
			}
			validateOutput(t, "get_workflows", res)
			var fromText any
			if err := json.Unmarshal([]byte(res.Content[0].(*mcp.TextContent).Text), &fromText); err != nil || !reflect.DeepEqual(fromText, res.StructuredContent) {
				t.Errorf("text content does not match structuredContent (%v)", err)
			}
			env := res.StructuredContent.(map[string]any)
			wantTarget := target
			if wantTarget == "local" {
				wantTarget = "dev"
			}
			if env["target"] != wantTarget || env["complete"] != true || env["next_call"] != nil {
				t.Errorf("envelope = %#v, want target %v, complete true and next_call null", env, wantTarget)
			}
			result := env["result"].([]any)
			if len(result) != len(workflows) {
				t.Fatalf("result = %#v, want an entry for each of %v", result, workflows)
			}
			entries := []map[string]any{}
			for i, e := range result {
				entry := e.(map[string]any)
				if entry["workflow_id"] != workflows[i]["workflow_id"] || entry["run_id"] != workflows[i]["run_id"] {
					t.Errorf("entry %d = %#v, want the workflow_id and run_id of %v", i, entry, workflows[i])
				}
				entries = append(entries, entry)
			}
			return entries
		}
		getRuns := func(t *testing.T, target string, workflows ...map[string]any) []map[string]any {
			t.Helper()
			runs := []map[string]any{}
			for _, entry := range getWorkflows(t, target, workflows...) {
				run, _ := entry["run"].(map[string]any)
				if run == nil || entry["error"] != nil {
					t.Fatalf("entry = %#v, want a run and no error", entry)
				}
				if _, err := time.Parse(time.RFC3339, run["observed_at"].(string)); err != nil || !strings.HasSuffix(run["observed_at"].(string), "Z") {
					t.Errorf("observed_at = %v, want a UTC RFC 3339 time", run["observed_at"])
				}
				runs = append(runs, run)
			}
			return runs
		}
		check := func(t *testing.T, run map[string]any, want map[string]any) {
			t.Helper()
			for k, v := range want {
				if !reflect.DeepEqual(run[k], v) {
					t.Errorf("%s = %#v, want %#v", k, run[k], v)
				}
			}
		}
		empty := []any{}

		t.Run("failed", func(t *testing.T) {
			var scheduledID, startedID int64
			activityIDs := map[int64]string{}
			for iter := c.GetWorkflowHistory(ctx, "order-88231", failed.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT); iter.HasNext(); {
				e, err := iter.Next()
				if err != nil {
					t.Fatal(err)
				}
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					activityIDs[e.GetEventId()] = a.GetActivityId()
				}
				if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
					scheduledID, startedID = a.GetScheduledEventId(), a.GetStartedEventId()
				}
			}
			if scheduledID == 0 {
				t.Fatal("order-88231's history has no ActivityTaskFailed event")
			}
			for _, run := range getRuns(t, "local",
				map[string]any{"workflow_id": "order-88231"},
				map[string]any{"workflow_id": "order-88231", "run_id": failed.GetRunID()},
				// A null run_id is an omitted run_id.
				map[string]any{"workflow_id": "order-88231", "run_id": nil},
			) {
				check(t, run, map[string]any{
					"workflow_id":           "order-88231",
					"run_id":                failed.GetRunID(),
					"type":                  "OrderWorkflow",
					"status":                "Failed",
					"task_queue":            fixture.TaskQueue,
					"parent":                nil,
					"pending_activities":    empty,
					"pending_children":      empty,
					"pending_workflow_task": nil,
					"memo":                  map[string]any{},
					"result":                nil,
					"new_execution_run_id":  nil,
					"failure": map[string]any{
						"message":     "activity error",
						"kind":        "ActivityFailure",
						"stack_trace": "",
						"application": nil,
						"timeout":     nil,
						"canceled":    nil,
						"terminated":  nil,
						"server":      nil,
						"activity": map[string]any{
							"scheduled_event_id": float64(scheduledID),
							"started_event_id":   float64(startedID),
							"identity":           "test-client",
							"activity_type":      map[string]any{"name": "enrich_product"},
							"activity_id":        activityIDs[scheduledID],
							"retry_state":        "MaximumAttemptsReached",
						},
						"child_workflow_execution": nil,
						"nexus_operation":          nil,
						"nexus_handler":            nil,
						"details":                  empty,
						"encoded_attributes":       nil,
						"last_heartbeat_details":   empty,
						"cause": map[string]any{
							"message":                  "503 Service Unavailable from catalog service",
							"kind":                     "ApplicationFailure",
							"stack_trace":              "",
							"application":              map[string]any{"type": "CatalogServiceUnavailable", "non_retryable": false, "next_retry_delay": nil, "category": "Unspecified"},
							"timeout":                  nil,
							"canceled":                 nil,
							"terminated":               nil,
							"server":                   nil,
							"activity":                 nil,
							"child_workflow_execution": nil,
							"nexus_operation":          nil,
							"nexus_handler":            nil,
							"details":                  empty,
							"encoded_attributes":       nil,
							"last_heartbeat_details":   empty,
							"cause":                    nil,
						},
					},
				})
				if run["close_time"] == nil || run["start_time"] == nil {
					t.Errorf("start_time = %v, close_time = %v, want both set", run["start_time"], run["close_time"])
				}
				if got := run["search_attributes"].(map[string]any)["OrderId"]; got != "88231" {
					t.Errorf("search attribute OrderId = %#v, want %q", got, "88231")
				}
			}
		})

		t.Run("found, missing and invalid workflows, in the order given", func(t *testing.T) {
			entries := getWorkflows(t, "dev",
				map[string]any{"workflow_id": "order-completed"},
				map[string]any{"workflow_id": "order-0"},
				map[string]any{"workflow_id": "order-88231", "run_id": latestRunID},
				map[string]any{"workflow_id": "order-88231", "run_id": "not-a-run-id"},
				map[string]any{"workflow_id": "continue-once"},
			)
			for i, want := range []struct {
				result        []any
				code, message string
			}{
				{result: []any{decoded(map[string]any{"enrichment": "product-enriched:1", "payment": "payment-authorized:1"})}},
				{code: "not_found", message: "workflow not found"},
				{code: "not_found", message: "workflow execution not found for workflow ID "},
				{code: "invalid_argument", message: "Invalid RunId."},
				{result: []any{decoded(true)}},
			} {
				run, _ := entries[i]["run"].(map[string]any)
				got, _ := entries[i]["error"].(map[string]any)
				if want.code == "" {
					if got != nil || run == nil || !reflect.DeepEqual(run["result"], want.result) {
						t.Errorf("entry %d = %#v, want a run with result %#v", i, entries[i], want.result)
					}
					continue
				}
				if msg, _ := got["message"].(string); run != nil || got["code"] != want.code || got["retryable"] != false || !strings.HasPrefix(msg, want.message) || len(got) != 3 {
					t.Errorf("entry %d = %#v, want no run and error code %s with a message starting %q", i, entries[i], want.code, want.message)
				}
			}
		})

		t.Run("typed search attributes", func(t *testing.T) {
			res := callGetWorkflows(t, map[string]any{"target": "dev", "workflows": []any{map[string]any{"workflow_id": "order-typed"}}})
			if res.IsError {
				t.Fatalf("tool returned an error: %s", res.Content[0].(*mcp.TextContent).Text)
			}
			validateOutput(t, "get_workflows", res)
			dec := json.NewDecoder(strings.NewReader(res.Content[0].(*mcp.TextContent).Text))
			dec.UseNumber()
			var env map[string]any
			if err := dec.Decode(&env); err != nil {
				t.Fatal(err)
			}
			got := env["result"].([]any)[0].(map[string]any)["run"].(map[string]any)["search_attributes"].(map[string]any)
			want := map[string]any{
				"SaInt":         json.Number("9007199254740993"),
				"SaDouble":      json.Number("1.5"),
				"SaBool":        true,
				"SaKeyword":     "k",
				"SaText":        "some text",
				"SaDatetime":    "2026-03-04T05:06:07Z",
				"SaKeywordList": []any{"a", "b"},
			}
			for k, v := range want {
				if !reflect.DeepEqual(got[k], v) {
					t.Errorf("search attribute %s = %#v, want %#v", k, got[k], v)
				}
			}
		})

		t.Run("completed", func(t *testing.T) {
			check(t, getRuns(t, "dev", map[string]any{"workflow_id": "order-completed"})[0], map[string]any{
				"run_id":  completed.GetRunID(),
				"status":  "Completed",
				"result":  []any{decoded(map[string]any{"enrichment": "product-enriched:1", "payment": "payment-authorized:1"})},
				"failure": nil,
				"memo":    map[string]any{"note": decoded("gift")},
			})
		})

		t.Run("payload handling", func(t *testing.T) {
			const unauthorized = "the codec server responded HTTP 401 Unauthorized"
			result := map[string]string{"enrichment": "product-enriched:1", "payment": "payment-authorized:1"}
			for _, tt := range []struct {
				target       string
				result, memo map[string]any
			}{
				{"dev-passthrough", stored(t, result), stored(t, "gift")},
				{"dev-omit", omitted(t, "payload_handling", "", result), omitted(t, "payload_handling", "", "gift")},
				{"dev-unauthorized", omitted(t, "decode_failed", unauthorized, result), omitted(t, "decode_failed", unauthorized, "gift")},
				{"dev-unredacted", omitted(t, "redaction_failed", unredacted, result), omitted(t, "redaction_failed", unredacted, "gift")},
			} {
				t.Run(tt.target, func(t *testing.T) {
					check(t, getRuns(t, tt.target, map[string]any{"workflow_id": "order-completed"})[0], map[string]any{
						"run_id":  completed.GetRunID(),
						"status":  "Completed",
						"result":  []any{tt.result},
						"failure": nil,
						"memo":    map[string]any{"note": tt.memo},
					})
				})
			}
		})

		t.Run("continued as new", func(t *testing.T) {
			runs := getRuns(t, "dev", map[string]any{"workflow_id": "continue-once", "run_id": firstRunID}, map[string]any{"workflow_id": "continue-once"})
			check(t, runs[0], map[string]any{
				"run_id":               firstRunID,
				"status":               "ContinuedAsNew",
				"result":               nil,
				"new_execution_run_id": latestRunID,
			})
			check(t, runs[1], map[string]any{
				"run_id":               latestRunID,
				"status":               "Completed",
				"result":               []any{decoded(true)},
				"new_execution_run_id": nil,
			})
		})

		t.Run("running", func(t *testing.T) {
			run := getRuns(t, "dev", map[string]any{"workflow_id": "order-running"})[0]
			check(t, run, map[string]any{
				"run_id":     running.GetRunID(),
				"status":     "Running",
				"close_time": nil,
				"result":     nil,
				"failure":    nil,
			})
			activities := run["pending_activities"].([]any)
			if len(activities) != 1 {
				t.Fatalf("pending_activities = %#v, want one", activities)
			}
			pending := activities[0].(map[string]any)
			check(t, pending, map[string]any{
				"type":                "enrich_product",
				"state":               "Scheduled",
				"attempt":             float64(2),
				"last_heartbeat_time": nil,
				"heartbeat_details":   empty,
			})
			if pending["scheduled_time"] == nil {
				t.Error("scheduled_time = nil, want it set")
			}
			if f, _ := pending["last_failure"].(map[string]any); f["message"] != "503 Service Unavailable from catalog service" {
				t.Errorf("last_failure = %#v, want the catalog failure", pending["last_failure"])
			}
		})

		t.Run("parent and pending child", func(t *testing.T) {
			runs := getRuns(t, "dev", map[string]any{"workflow_id": "order-parent"}, map[string]any{"workflow_id": "order-child"})
			check(t, runs[0], map[string]any{
				"run_id": parent.GetRunID(),
				"status": "Running",
				"parent": nil,
				"pending_children": []any{map[string]any{
					"workflow_id":         "order-child",
					"run_id":              child.GetRunId(),
					"type":                "waitForSignal",
					"initiated_id":        float64(child.GetInitiatedId()),
					"parent_close_policy": "Terminate",
				}},
			})
			check(t, runs[1], map[string]any{
				"run_id":           child.GetRunId(),
				"type":             "waitForSignal",
				"parent":           map[string]any{"workflow_id": "order-parent", "run_id": parent.GetRunID()},
				"pending_children": empty,
			})
		})

		t.Run("heartbeating activity", func(t *testing.T) {
			run := getRuns(t, "dev", map[string]any{"workflow_id": "order-heartbeating"})[0]
			check(t, run, map[string]any{"run_id": heartbeating.GetRunID(), "status": "Running"})
			activities := run["pending_activities"].([]any)
			if len(activities) != 1 {
				t.Fatalf("pending_activities = %#v, want one", activities)
			}
			pending := activities[0].(map[string]any)
			check(t, pending, map[string]any{
				"type":              "heartbeatThenWait",
				"state":             "Started",
				"attempt":           float64(1),
				"last_failure":      nil,
				"heartbeat_details": []any{decoded("progress-42")},
			})
			if pending["last_heartbeat_time"] == nil || pending["last_started_time"] == nil {
				t.Errorf("last_heartbeat_time = %v, last_started_time = %v, want both set", pending["last_heartbeat_time"], pending["last_started_time"])
			}
		})

		t.Run("pending workflow task", func(t *testing.T) {
			run := getRuns(t, "dev", map[string]any{"workflow_id": "order-unpolled"})[0]
			check(t, run, map[string]any{
				"run_id":         unpolled.GetRunID(),
				"status":         "Running",
				"task_queue":     "unpolled",
				"history_length": float64(2),
			})
			task, _ := run["pending_workflow_task"].(map[string]any)
			check(t, task, map[string]any{"state": "Scheduled", "attempt": float64(1), "started_time": nil})
			if task["scheduled_time"] == nil || task["original_scheduled_time"] == nil {
				t.Errorf("pending_workflow_task = %#v, want scheduled_time and original_scheduled_time set", task)
			}
		})

		t.Run("delayed start", func(t *testing.T) {
			run := getRuns(t, "dev", map[string]any{"workflow_id": "order-delayed"})[0]
			check(t, run, map[string]any{"run_id": delayed.GetRunID(), "status": "Running"})
			startTime, startErr := time.Parse(time.RFC3339Nano, fmt.Sprint(run["start_time"]))
			executionTime, executionErr := time.Parse(time.RFC3339Nano, fmt.Sprint(run["execution_time"]))
			if startErr != nil || executionErr != nil || executionTime.Sub(startTime) != time.Hour {
				t.Errorf("start_time = %v, execution_time = %v, want execution_time one hour after start_time", run["start_time"], run["execution_time"])
			}
		})

		t.Run("application failure details", func(t *testing.T) {
			check(t, getRuns(t, "dev", map[string]any{"workflow_id": "order-rejected"})[0], map[string]any{
				"run_id": rejected.GetRunID(),
				"status": "Failed",
				"failure": map[string]any{
					"message":                  "order rejected",
					"kind":                     "ApplicationFailure",
					"stack_trace":              "",
					"application":              map[string]any{"type": "OrderRejected", "non_retryable": false, "next_retry_delay": nil, "category": "Unspecified"},
					"timeout":                  nil,
					"canceled":                 nil,
					"terminated":               nil,
					"server":                   nil,
					"activity":                 nil,
					"child_workflow_execution": nil,
					"nexus_operation":          nil,
					"nexus_handler":            nil,
					"details":                  []any{decoded("detail-1")},
					"encoded_attributes":       nil,
					"last_heartbeat_details":   empty,
					"cause":                    nil,
				},
			})
		})

		t.Run("terminated", func(t *testing.T) {
			check(t, getRuns(t, "dev", map[string]any{"workflow_id": "order-terminated"})[0], map[string]any{
				"status": "Terminated",
				"failure": map[string]any{
					"message":                  "stopped by test",
					"kind":                     "TerminatedFailure",
					"stack_trace":              "",
					"application":              nil,
					"timeout":                  nil,
					"canceled":                 nil,
					"terminated":               map[string]any{"identity": "test-client"},
					"server":                   nil,
					"activity":                 nil,
					"child_workflow_execution": nil,
					"nexus_operation":          nil,
					"nexus_handler":            nil,
					"details":                  empty,
					"encoded_attributes":       nil,
					"last_heartbeat_details":   empty,
					"cause":                    nil,
				},
			})
		})

		t.Run("canceled", func(t *testing.T) {
			check(t, getRuns(t, "dev", map[string]any{"workflow_id": "order-canceled"})[0], map[string]any{
				"status": "Canceled",
				"failure": map[string]any{
					"message":                  "",
					"kind":                     "CanceledFailure",
					"stack_trace":              "",
					"application":              nil,
					"timeout":                  nil,
					"canceled":                 nil,
					"terminated":               nil,
					"server":                   nil,
					"activity":                 nil,
					"child_workflow_execution": nil,
					"nexus_operation":          nil,
					"nexus_handler":            nil,
					"details":                  empty,
					"encoded_attributes":       nil,
					"last_heartbeat_details":   empty,
					"cause":                    nil,
				},
			})
		})

		found := map[string]any{"workflow_id": "order-88231"}
		errorTests := []struct {
			name          string
			args          any
			code          string
			messagePrefix string
			retryable     bool
			calls         float64
		}{
			{"unknown target", map[string]any{"target": "nope", "workflows": []any{found}}, "not_found", `unknown target "nope"`, false, 0},
			{"array arguments", []any{"dev", "order-88231"}, "invalid_argument", "", false, 0},
			{"unknown namespace", map[string]any{"target": "misconfigured", "workflows": []any{found}}, "temporal_unavailable", "workflows[0]: Namespace nosuchns is not found.", false, 1},
			{"unreachable target", map[string]any{"target": "down", "workflows": []any{found}}, "temporal_unavailable", "workflows[0]: could not connect to the Temporal server", true, float64(1 + len(retryDelays))},
		}
		for _, tt := range errorTests {
			t.Run(tt.name, func(t *testing.T) {
				records.Reset()
				got := errorContent(t, callGetWorkflows(t, tt.args))
				if msg, _ := got["message"].(string); got["code"] != tt.code || got["retryable"] != tt.retryable || !strings.HasPrefix(msg, tt.messagePrefix) || len(got) != 3 {
					t.Errorf("error = %#v, want code %s, retryable %v and a message starting %q", got, tt.code, tt.retryable, tt.messagePrefix)
				}
				if calls := temporalCalls(t); calls != tt.calls {
					t.Errorf("temporal_calls = %v, want %v", calls, tt.calls)
				}
			})
		}
	})

	callTool := func(t *testing.T, name string, args map[string]any) map[string]any {
		t.Helper()
		res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		if res.IsError {
			t.Fatalf("%s returned an error: %s", name, res.Content[0].(*mcp.TextContent).Text)
		}
		validateOutput(t, name, res)
		return res.StructuredContent.(map[string]any)
	}
	callToolError := func(t *testing.T, name string, args map[string]any) map[string]any {
		t.Helper()
		res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		return errorContent(t, res)
	}

	t.Run("search_workflows", func(t *testing.T) {
		t.Run("pages through next_call", func(t *testing.T) {
			name, args := "search_workflows", map[string]any{"target": "local", "query": pagesQuery, "fields": []any{"workflow_id", "ExecutionStatus", "run_id", "OrderId"}, "page_size": 2}
			seen := map[string]bool{}
			for calls := 1; ; calls++ {
				env := callTool(t, name, args)
				for _, w := range env["result"].(map[string]any)["workflows"].([]any) {
					row := w.(map[string]any)
					id := row["workflow_id"].(string)
					want := map[string]any{"workflow_id": id, "run_id": row["run_id"], "ExecutionStatus": "Completed", "OrderId": id}
					if seen[id] || row["run_id"] == "" || !reflect.DeepEqual(row, want) {
						t.Errorf("row %#v: want %#v, once", row, want)
					}
					seen[id] = true
				}
				if env["complete"] == true {
					if env["next_call"] != nil {
						t.Errorf("next_call = %#v on the last page, want null", env["next_call"])
					}
					break
				}
				if calls == len(pages) {
					t.Fatalf("still not complete after %d pages of 2", calls)
				}
				next := env["next_call"].(map[string]any)
				name, args = next["name"].(string), next["arguments"].(map[string]any)
				if args["target"] != "dev" {
					t.Errorf("next_call target = %v, want the target's name, dev", args["target"])
				}
			}
			if len(seen) != len(pages) {
				t.Errorf("workflows = %v, want %v", seen, pages)
			}
		})

		t.Run("typed search attributes", func(t *testing.T) {
			res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "search_workflows", Arguments: map[string]any{
				"target": "dev",
				"query":  "WorkflowId = 'order-typed'",
				"fields": []any{"SaInt", "SaDouble", "SaBool", "SaKeyword", "SaText", "SaDatetime", "SaKeywordList"},
			}})
			if err != nil || res.IsError {
				t.Fatalf("search_workflows: %v %+v", err, res)
			}
			dec := json.NewDecoder(strings.NewReader(res.Content[0].(*mcp.TextContent).Text))
			dec.UseNumber()
			var env map[string]any
			if err := dec.Decode(&env); err != nil {
				t.Fatal(err)
			}
			got := env["result"].(map[string]any)["workflows"].([]any)[0].(map[string]any)
			delete(got, "workflow_id")
			delete(got, "run_id")
			// SQLite Visibility rounds SaInt's 9007199254740993 to 2^53, so expect what Visibility returns; get_workflows' test covers full precision.
			listed, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: "WorkflowId = 'order-typed'"})
			if err != nil || len(listed.GetExecutions()) != 1 {
				t.Fatalf("ListWorkflow: %v, %d executions", err, len(listed.GetExecutions()))
			}
			var saInt int64
			if err := converter.GetDefaultDataConverter().FromPayload(listed.GetExecutions()[0].GetSearchAttributes().GetIndexedFields()["SaInt"], &saInt); err != nil {
				t.Fatal(err)
			}
			want := map[string]any{
				"SaInt":         json.Number(fmt.Sprint(saInt)),
				"SaDouble":      json.Number("1.5"),
				"SaBool":        true,
				"SaKeyword":     "k",
				"SaText":        "some text",
				"SaDatetime":    "2026-03-04T05:06:07Z",
				"SaKeywordList": []any{"a", "b"},
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("search attributes = %#v, want %#v", got, want)
			}
		})

		t.Run("every core search attribute", func(t *testing.T) {
			// Temporal keeps these out of a run's search attribute map, so search_workflows must read each from the run or it comes back null.
			core := sadefs.System()
			env := callTool(t, "search_workflows", map[string]any{"target": "dev", "query": "WorkflowId IN ('order-completed', 'order-child')", "fields": slices.Collect(maps.Keys(core))})
			rows := map[string]map[string]any{}
			for _, w := range env["result"].(map[string]any)["workflows"].([]any) {
				rows[w.(map[string]any)["workflow_id"].(string)] = w.(map[string]any)
			}
			for name, typ := range core {
				set := false
				for id, row := range rows {
					if row[name] == nil {
						continue
					}
					set = true
					var ok bool
					switch typ {
					case enumspb.INDEXED_VALUE_TYPE_KEYWORD:
						_, ok = row[name].(string)
					case enumspb.INDEXED_VALUE_TYPE_INT:
						_, ok = row[name].(float64)
					case enumspb.INDEXED_VALUE_TYPE_DATETIME:
						s, _ := row[name].(string)
						_, err := time.Parse(time.RFC3339Nano, s)
						ok = err == nil
					}
					if !ok {
						t.Errorf("%s of %s = %#v, want a %s", name, id, row[name], typ)
					}
				}
				if !set {
					t.Errorf("%s is null on every run, want it read from the run", name)
				}
			}
			want := map[string]map[string]any{
				"order-completed": {"WorkflowId": "order-completed", "RunId": completed.GetRunID(), "WorkflowType": "OrderWorkflow", "ExecutionStatus": "Completed", "TaskQueue": fixture.TaskQueue,
					"ParentWorkflowId": nil, "ParentRunId": nil, "RootWorkflowId": "order-completed", "RootRunId": completed.GetRunID()},
				"order-child": {"WorkflowId": "order-child", "RunId": child.GetRunId(), "WorkflowType": "waitForSignal", "ExecutionStatus": "Running", "TaskQueue": fixture.TaskQueue,
					"ParentWorkflowId": "order-parent", "ParentRunId": parent.GetRunID(), "RootWorkflowId": "order-parent", "RootRunId": parent.GetRunID(),
					"CloseTime": nil, "ExecutionDuration": nil, "HistoryLength": nil, "HistorySizeBytes": nil, "StateTransitionCount": nil},
			}
			for id, attrs := range want {
				for name, v := range attrs {
					if got := rows[id][name]; got != v {
						t.Errorf("%s of %s = %#v, want %#v", name, id, got, v)
					}
				}
			}
		})

		t.Run("next_call when query is omitted", func(t *testing.T) {
			env := callTool(t, "search_workflows", map[string]any{"target": "local", "page_size": 2})
			next := env["next_call"].(map[string]any)
			callTool(t, next["name"].(string), next["arguments"].(map[string]any))
		})

		first := callTool(t, "search_workflows", map[string]any{"target": "dev", "query": pagesQuery, "page_size": 2})
		continuation := first["next_call"].(map[string]any)["arguments"].(map[string]any)["continuation"]
		errorTests := []struct {
			name          string
			tool          string
			args          map[string]any
			code          string
			messagePrefix string
		}{
			{"continuation for another query", "search_workflows", map[string]any{"target": "dev", "query": "WorkflowType = 'OrderWorkflow'", "continuation": continuation}, "continuation_invalid", "continuation is not one"},
			{"continuation for another target", "search_workflows", map[string]any{"target": "misconfigured", "query": pagesQuery, "continuation": continuation}, "continuation_invalid", "continuation is not one"},
			{"garbage continuation", "search_workflows", map[string]any{"target": "dev", "query": pagesQuery, "continuation": "not-a-continuation"}, "continuation_invalid", "continuation is not one"},
			{"oversized continuation", "search_workflows", map[string]any{"target": "dev", "query": pagesQuery, "continuation": strings.Repeat("A", 4097)}, "continuation_invalid", "continuation is not one"},
			{"fields the target lacks", "search_workflows", map[string]any{"target": "dev", "fields": []any{"NoSuchAttribute", "ExecutionStatus", "status", "SaInt", "TemporalNoSuchAttribute", "saInt"}}, "invalid_argument",
				`these fields are not search attributes on target dev: "NoSuchAttribute", "status", "TemporalNoSuchAttribute", "saInt"; call list_search_attributes for the target's search attributes`},
			{"unknown attribute in the query", "search_workflows", map[string]any{"target": "dev", "query": "NoSuchAttribute = 'x'"}, "invalid_query", "invalid query"},
			{"unknown attribute in a count", "count_workflows", map[string]any{"target": "dev", "query": "NoSuchAttribute = 'x'"}, "invalid_query", "invalid query"},
		}
		for _, tt := range errorTests {
			t.Run(tt.name, func(t *testing.T) {
				got := callToolError(t, tt.tool, tt.args)
				if msg, _ := got["message"].(string); got["code"] != tt.code || got["retryable"] != false || !strings.HasPrefix(msg, tt.messagePrefix) || msg == "" {
					t.Errorf("error = %#v, want code %s and a message starting %q", got, tt.code, tt.messagePrefix)
				}
			})
		}
	})

	t.Run("count_workflows", func(t *testing.T) {
		env := callTool(t, "count_workflows", map[string]any{"target": "dev", "query": pagesQuery})
		if want := map[string]any{"count": float64(len(pages)), "groups": []any{}}; !reflect.DeepEqual(env["result"], want) || env["complete"] != true {
			t.Errorf("envelope = %#v, want result %#v and complete true", env, want)
		}
		env = callTool(t, "count_workflows", map[string]any{"target": "dev", "query": "WorkflowId IN ('order-88231', 'order-completed', 'order-running', 'order-terminated', 'order-canceled')", "group_by": "ExecutionStatus"})
		result := env["result"].(map[string]any)
		groups := map[any]any{}
		for _, g := range result["groups"].([]any) {
			groups[g.(map[string]any)["value"]] = g.(map[string]any)["count"]
		}
		want := map[any]any{"Failed": 1.0, "Completed": 1.0, "Running": 1.0, "Terminated": 1.0, "Canceled": 1.0}
		if result["count"] != 5.0 || !reflect.DeepEqual(groups, want) {
			t.Errorf("result = %#v, want count 5 and groups %v", result, want)
		}
		all := callTool(t, "count_workflows", map[string]any{"target": "local"})["result"].(map[string]any)
		byStatus := callTool(t, "count_workflows", map[string]any{"target": "local", "group_by": "ExecutionStatus"})["result"].(map[string]any)
		sum := 0.0
		for _, g := range byStatus["groups"].([]any) {
			sum += g.(map[string]any)["count"].(float64)
		}
		if all["count"].(float64) < float64(len(pages)) || byStatus["count"] != all["count"] || sum != all["count"] {
			t.Errorf("without a query: count = %v, grouped count = %v with groups summing to %v; want every run, in both", all["count"], byStatus["count"], sum)
		}
	})

	t.Run("list_search_attributes", func(t *testing.T) {
		env := callTool(t, "list_search_attributes", map[string]any{"target": "dev"})
		if env["target"] != "dev" || env["complete"] != true {
			t.Errorf("envelope = %#v, want target dev and complete true", env)
		}
		custom := map[string]any{}
		for _, a := range env["result"].(map[string]any)["search_attributes"].([]any) {
			attr := a.(map[string]any)
			switch attr["category"] {
			case "custom":
				custom[attr["name"].(string)] = attr["type"]
			case "system":
			default:
				t.Errorf("attribute %#v has an unknown category", attr)
			}
		}
		wantCustom := map[string]any{"OrderId": "Keyword", "SaInt": "Int", "SaDouble": "Double", "SaBool": "Bool", "SaKeyword": "Keyword", "SaText": "Text", "SaDatetime": "Datetime", "SaKeywordList": "KeywordList", "Domain": "Keyword"}
		if !reflect.DeepEqual(custom, wantCustom) {
			t.Errorf("custom attributes = %v, want %v", custom, wantCustom)
		}
	})

	t.Run("fields checked against the target's search attributes", func(t *testing.T) {
		search := func(t *testing.T, target string, fields ...any) (*mcp.CallToolResult, float64) {
			t.Helper()
			records.Reset()
			res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "search_workflows", Arguments: map[string]any{"target": target, "fields": fields, "page_size": 1}})
			if err != nil {
				t.Fatal(err)
			}
			return res, temporalCalls(t)
		}
		// misconfigured's search attributes cannot be listed, so a core attribute passes without trying, and another
		// attribute runs the search unchecked after the failed listing.
		if _, calls := search(t, "misconfigured", "ExecutionStatus"); calls != 1 {
			t.Errorf("core attribute: temporal_calls = %v, want 1, the search alone", calls)
		}
		if _, calls := search(t, "misconfigured", "SaInt"); calls != 2 {
			t.Errorf("attribute on a target that cannot be listed: temporal_calls = %v, want 2, the failed list and the search", calls)
		}
		addSearchAttribute := func(t *testing.T, name string) {
			t.Helper()
			if _, err := c.OperatorService().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
				Namespace:        "default",
				SearchAttributes: map[string]enumspb.IndexedValueType{name: enumspb.INDEXED_VALUE_TYPE_KEYWORD},
			}); err != nil {
				t.Fatal(err)
			}
			for {
				listed, err := c.OperatorService().ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: "default"})
				if err != nil {
					t.Fatal(err)
				}
				if _, ok := listed.GetCustomAttributes()[name]; ok {
					return
				}
				select {
				case <-ctx.Done():
					t.Fatalf("timed out waiting for %s to be listed", name)
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
		if res, _ := search(t, "dev", "status"); !res.IsError || errorContent(t, res)["code"] != "invalid_argument" {
			t.Errorf("attribute not added yet: isError = %v, want invalid_argument", res.IsError)
		}
		addSearchAttribute(t, "status")
		if res, calls := search(t, "dev", "status"); res.IsError || calls != 2 {
			t.Errorf("attribute added since the list: isError = %v, temporal_calls = %v; want the list and the search", res.IsError, calls)
		}
		if res, calls := search(t, "dev", "status"); res.IsError || calls != 1 {
			t.Errorf("attribute added since the list, again: isError = %v, temporal_calls = %v; want a search alone", res.IsError, calls)
		}
		addSearchAttribute(t, "type")
		callTool(t, "list_search_attributes", map[string]any{"target": "dev"})
		if res, calls := search(t, "dev", "type"); res.IsError || calls != 1 {
			t.Errorf("attribute added and then listed: isError = %v, temporal_calls = %v; want a search alone", res.IsError, calls)
		}
	})

	callCounted := func(t *testing.T, name string, args map[string]any) (map[string]any, float64) {
		t.Helper()
		records.Reset()
		env := callTool(t, name, args)
		return env, temporalCalls(t)
	}
	historyEvents := func(env map[string]any) []map[string]any {
		events := []map[string]any{}
		for _, e := range env["result"].(map[string]any)["events"].([]any) {
			events = append(events, e.(map[string]any))
		}
		return events
	}
	typesOf := func(events []map[string]any) []string {
		types := []string{}
		for _, e := range events {
			types = append(types, e["event_type"].(string))
		}
		return types
	}
	attributes := func(e map[string]any) map[string]any { return e["attributes"].(map[string]any) }
	pageThrough := func(t *testing.T, name string, args map[string]any) ([]map[string]any, []float64) {
		t.Helper()
		var events []map[string]any
		var calls []float64
		for {
			env, n := callCounted(t, name, args)
			events, calls = append(events, historyEvents(env)...), append(calls, n)
			if env["complete"] == true {
				if env["next_call"] != nil {
					t.Errorf("next_call = %#v on a complete call, want null", env["next_call"])
				}
				return events, calls
			}
			if len(calls) == 100 {
				t.Fatal("still not complete after 100 calls")
			}
			next := env["next_call"].(map[string]any)
			name, args = next["name"].(string), next["arguments"].(map[string]any)
		}
	}
	waitForBacklog := func(t *testing.T, queue string, typ enumspb.TaskQueueType, n int64) {
		t.Helper()
		waitUntil(ctx, t, fmt.Sprintf("a backlog of %d on %s", n, queue), func() bool {
			resp, err := c.WorkflowService().DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: "default", TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, TaskQueueType: typ, ReportStats: true})
			if err != nil {
				t.Fatal(err)
			}
			return resp.GetStats().GetApproximateBacklogCount() == n
		})
	}
	taskQueues := func(env map[string]any) []map[string]any {
		queues := []map[string]any{}
		for _, q := range env["result"].([]any) {
			queues = append(queues, q.(map[string]any))
		}
		return queues
	}
	section := func(q map[string]any, typ string) map[string]any {
		s, _ := q[typ].(map[string]any)
		return s
	}
	identities := func(s map[string]any) []string {
		ids := []string{}
		for _, p := range s["pollers"].([]any) {
			ids = append(ids, p.(map[string]any)["identity"].(string))
		}
		return ids
	}

	t.Run("get_workflow_history", func(t *testing.T) {
		desc, err := c.DescribeWorkflowExecution(ctx, "order-88231", "")
		if err != nil {
			t.Fatal(err)
		}
		length := desc.GetWorkflowExecutionInfo().GetHistoryLength()
		ids := func(events []map[string]any) []float64 {
			out := []float64{}
			for _, e := range events {
				out = append(out, e["event_id"].(float64))
			}
			return out
		}
		input := decoded(map[string]any{"order_id": "88231", "catalog_should_fail": true, "retry_interval_seconds": float64(1)})

		var scheduledID, failedID int64
		t.Run("failures", func(t *testing.T) {
			env := callTool(t, "get_workflow_history", map[string]any{"target": "local", "workflow_id": "order-88231", "event_types": []any{"failures"}})
			events := historyEvents(env)
			if env["target"] != "dev" || env["complete"] != true || env["next_call"] != nil {
				t.Errorf("envelope = %#v, want target dev, complete and no next_call", env)
			}
			if got, want := typesOf(events), []string{"ActivityTaskFailed", "WorkflowExecutionFailed"}; !slices.Equal(got, want) {
				t.Fatalf("event types = %v, want %v", got, want)
			}
			failedID = int64(events[0]["event_id"].(float64))
			scheduledID = int64(attributes(events[0])["scheduled_event_id"].(float64))
		})

		t.Run("latest run", func(t *testing.T) {
			env := callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "continue-once", "order": "newest_first", "limit": 1})
			if run, got := env["result"].(map[string]any)["run_id"], typesOf(historyEvents(env)); run != latestRunID || !slices.Equal(got, []string{"WorkflowExecutionCompleted"}) {
				t.Errorf("run_id = %v, event types = %v; want run %s and its WorkflowExecutionCompleted", run, got, latestRunID)
			}
		})

		t.Run("attributes", func(t *testing.T) {
			events := historyEvents(callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "event_range": map[string]any{"last": scheduledID}}))
			started, scheduled := events[0], events[len(events)-1]
			a := attributes(started)
			if started["event_type"] != "WorkflowExecutionStarted" || !reflect.DeepEqual(a["input"], []any{input}) || !reflect.DeepEqual(a["workflow_type"], map[string]any{"name": "OrderWorkflow"}) ||
				!reflect.DeepEqual(a["search_attributes"], map[string]any{"OrderId": "88231"}) {
				t.Errorf("first event = %#v, want WorkflowExecutionStarted with the order's input, type and search attributes", started)
			}
			if scheduled["event_type"] != "ActivityTaskScheduled" {
				t.Fatalf("event %v = %#v, want ActivityTaskScheduled", scheduledID, scheduled)
			}
			a = attributes(scheduled)
			want := map[string]any{
				"activity_type":          map[string]any{"name": "enrich_product"},
				"input":                  []any{input},
				"start_to_close_timeout": "10s",
			}
			for k, v := range want {
				if !reflect.DeepEqual(a[k], v) {
					t.Errorf("%s = %#v, want %#v", k, a[k], v)
				}
			}
			if a["task_queue"].(map[string]any)["name"] != fixture.TaskQueue || a["retry_policy"].(map[string]any)["initial_interval"] != "1s" {
				t.Errorf("task_queue = %#v, retry_policy = %#v; want task queue %s and an initial interval of 1s", a["task_queue"], a["retry_policy"], fixture.TaskQueue)
			}
		})

		t.Run("payload handling", func(t *testing.T) {
			a := attributes(historyEvents(callTool(t, "get_workflow_history", map[string]any{"target": "dev-omit", "workflow_id": "order-88231", "limit": 1}))[0])
			input := omitted(t, "payload_handling", "", fixture.OrderInput{OrderID: "88231", CatalogShouldFail: true, RetryIntervalSeconds: 1})
			if !reflect.DeepEqual(a["input"], []any{input}) || !reflect.DeepEqual(a["search_attributes"], map[string]any{"OrderId": "88231"}) {
				t.Errorf("first event's input = %#v, search_attributes = %#v; want the input omitted with its encoding and size, and the search attributes decoded", a["input"], a["search_attributes"])
			}
		})

		t.Run("nexus links", func(t *testing.T) {
			if _, err := c.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{Spec: &nexuspb.EndpointSpec{
				Name:   "greeter",
				Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: handlerNamespace, TaskQueue: "greeter"}}},
			}}); err != nil {
				t.Fatal(err)
			}
			hc, err := client.NewClientFromExisting(c, client.Options{Namespace: handlerNamespace, DataConverter: encoded.DataConverter})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(hc.Close)
			service := nexus.NewService("greeter")
			if err := service.Register(greetOperation); err != nil {
				t.Fatal(err)
			}
			handler := worker.New(hc, "greeter", worker.Options{})
			handler.RegisterWorkflow(greet)
			handler.RegisterNexusService(service)
			caller := worker.New(c, "greeter-caller", worker.Options{})
			caller.RegisterWorkflow(callGreet)
			for _, w := range []worker.Worker{handler, caller} {
				if err := w.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(w.Stop)
			}
			run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "greet-caller", TaskQueue: "greeter-caller"}, callGreet, "ada")
			if err != nil {
				t.Fatal(err)
			}
			if err := run.Get(ctx, nil); err != nil {
				t.Fatal(err)
			}
			link := func(namespace, workflowID, runID string, eventID any, eventType string) []any {
				return []any{map[string]any{"workflow_event": map[string]any{"namespace": namespace, "workflow_id": workflowID, "run_id": runID, "event_ref": map[string]any{"event_id": eventID, "event_type": eventType}}}}
			}
			handled := callTool(t, "get_workflow_history", map[string]any{"target": "dev-handler", "workflow_id": "greet-ada", "event_types": []any{"WorkflowExecutionStarted"}})
			events := historyEvents(callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "greet-caller", "event_types": []any{"WorkflowExecutionStarted", "NexusOperationStarted"}}))
			if got := events[0]["links"]; !reflect.DeepEqual(got, []any{}) {
				t.Errorf("caller's WorkflowExecutionStarted links = %#v, want none", got)
			}
			started := events[1]
			if got, want := started["links"], link(handlerNamespace, "greet-ada", handled["result"].(map[string]any)["run_id"].(string), 1.0, "WorkflowExecutionStarted"); !reflect.DeepEqual(got, want) {
				t.Errorf("NexusOperationStarted links = %#v, want the handler's run in %s and its WorkflowExecutionStarted %#v", got, handlerNamespace, want)
			}
			// The server keeps the handler's link back to the caller on the completion callback, not in the event's links.
			callback := attributes(historyEvents(handled)[0])["completion_callbacks"].([]any)[0].(map[string]any)
			if got, want := callback["links"], link("default", "greet-caller", run.GetRunID(), attributes(started)["scheduled_event_id"], "NexusOperationScheduled"); !reflect.DeepEqual(got, want) {
				t.Errorf("handler's completion callback links = %#v, want the caller's NexusOperationScheduled %#v", got, want)
			}
		})

		t.Run("filters and order", func(t *testing.T) {
			all := []int64{}
			for id := length; id > 0; id-- {
				all = append(all, id)
			}
			oldestFirst := slices.Sorted(slices.Values(all))
			times := map[int64]time.Time{}
			for _, e := range historyEvents(callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "run_id": failed.GetRunID(), "limit": 100})) {
				times[int64(e["event_id"].(float64))], _ = time.Parse(time.RFC3339Nano, e["event_time"].(string))
			}
			within := func(after, before int64, ids []int64) []int64 {
				return slices.DeleteFunc(slices.Clone(ids), func(id int64) bool {
					return times[id].Before(times[after]) || before != 0 && times[id].After(times[before])
				})
			}
			tests := []struct {
				order       string
				eventTypes  []any
				first, last int64
				// The events whose event times bound time_range.
				after, before int64
				want          []int64
			}{
				{"newest_first", nil, 0, 0, 0, 0, all},
				{"newest_first", nil, 2, 4, 0, 0, []int64{4, 3, 2}},
				{"newest_first", nil, length + 10, 0, 0, 0, nil},
				{"newest_first", nil, length - 2, 0, 0, 0, []int64{length, length - 1, length - 2}},
				{"newest_first", nil, 0, 3, 0, 0, []int64{3, 2, 1}},
				{"oldest_first", nil, length - 2, 0, 0, 0, []int64{length - 2, length - 1, length}},
				{"oldest_first", nil, 0, 3, 0, 0, []int64{1, 2, 3}},
				{"oldest_first", []any{"failures"}, 0, length - 1, 0, 0, []int64{failedID}},
				{"oldest_first", []any{"failures"}, scheduledID, scheduledID, 0, 0, nil},
				{"oldest_first", nil, 0, 0, 5, scheduledID, within(5, scheduledID, oldestFirst)},
				{"newest_first", nil, 0, 0, 5, scheduledID, within(5, scheduledID, all)},
				{"newest_first", []any{"failures"}, 0, 0, 0, failedID, within(0, failedID, []int64{length, failedID})},
				{"oldest_first", nil, 3, length - 1, 5, 0, within(5, 0, oldestFirst[2:length-1])},
			}
			// Bounds in an offset other than UTC must compare as the same instants.
			offset := time.FixedZone("", -7*60*60)
			for _, tt := range tests {
				bounds, window := map[string]any{}, map[string]any{}
				if tt.first != 0 {
					bounds["first"] = tt.first
				}
				if tt.last != 0 {
					bounds["last"] = tt.last
				}
				if tt.after != 0 {
					window["after"] = times[tt.after].In(offset).Format(time.RFC3339Nano)
				}
				if tt.before != 0 {
					window["before"] = times[tt.before].In(offset).Format(time.RFC3339Nano)
				}
				args := map[string]any{"target": "dev", "workflow_id": "order-88231", "run_id": failed.GetRunID(), "order": tt.order, "limit": 100}
				if len(bounds) > 0 {
					args["event_range"] = bounds
				}
				if len(window) > 0 {
					args["time_range"] = window
				}
				if tt.eventTypes != nil {
					args["event_types"] = tt.eventTypes
				}
				env := callTool(t, "get_workflow_history", args)
				want := []float64{}
				for _, id := range tt.want {
					want = append(want, float64(id))
				}
				if got := ids(historyEvents(env)); !slices.Equal(got, want) || env["complete"] != true {
					t.Errorf("%s %v first %d last %d, times of events %d to %d: event IDs = %v, complete = %v; want %v, complete", tt.order, tt.eventTypes, tt.first, tt.last, tt.after, tt.before, got, env["complete"], want)
				}
			}
		})

		t.Run("pages one event at a time", func(t *testing.T) {
			events, calls := pageThrough(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "limit": 1})
			want := []float64{}
			for id := range length {
				want = append(want, float64(id+1))
			}
			if got := ids(events); !slices.Equal(got, want) {
				t.Errorf("event IDs = %v, want %v", got, want)
			}
			if calls[0] != 2 || slices.ContainsFunc(calls[1:], func(n float64) bool { return n != 1 }) {
				t.Errorf("temporal_calls = %v, want 2 for the first call, which finds the run, and 1 for each after", calls)
			}
		})

		t.Run("stops a filtered read after a fixed number of pages", func(t *testing.T) {
			if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-signaled", TaskQueue: "unpolled-signals"}, waitForSignal); err != nil {
				t.Fatal(err)
			}
			want := []float64{}
			for i := range 60 {
				if err := c.SignalWorkflow(ctx, "order-signaled", "", "note", i); err != nil {
					t.Fatal(err)
				}
				want = append(want, float64(i+3))
			}
			events, calls := pageThrough(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-signaled", "event_types": []any{"WorkflowExecutionSignaled"}, "limit": 100})
			if got := ids(events); !slices.Equal(got, want) {
				t.Fatalf("event IDs = %v, want %v", got, want)
			}
			if calls[0] != 1+maxHistoryPages || len(calls) < 2 {
				t.Errorf("temporal_calls = %v, want the run and %d pages for the first call, and more calls", calls, maxHistoryPages)
			}
			// Each signal is written as it arrives, so the window from the 10th signal's time to the 50th's holds just those signals.
			window := map[string]any{"after": events[9]["event_time"], "before": events[49]["event_time"]}
			oldestFirst := want[9:50]
			newestFirst := slices.Clone(oldestFirst)
			slices.Reverse(newestFirst)
			for order, want := range map[string][]float64{"oldest_first": oldestFirst, "newest_first": newestFirst} {
				events, calls := pageThrough(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-signaled", "time_range": window, "order": order, "limit": 100})
				if got := ids(events); !slices.Equal(got, want) || len(calls) < 2 {
					t.Errorf("%s: event IDs = %v over %d calls, want %v over at least 2", order, got, len(calls), want)
				}
			}
		})

		t.Run("newest first continues from the last event it returned", func(t *testing.T) {
			if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-signaled-newest", TaskQueue: "unpolled-signals"}, waitForSignal); err != nil {
				t.Fatal(err)
			}
			for range 4 {
				if err := c.SignalWorkflow(ctx, "order-signaled-newest", "", "note", nil); err != nil {
					t.Fatal(err)
				}
			}
			args := map[string]any{"target": "dev", "workflow_id": "order-signaled-newest", "event_types": []any{"WorkflowExecutionSignaled"}, "order": "newest_first", "limit": 1}
			env := callTool(t, "get_workflow_history", args)
			next, _ := env["next_call"].(map[string]any)
			if got := ids(historyEvents(env)); !slices.Equal(got, []float64{6}) || next == nil {
				t.Fatalf("first call: event IDs = %v, next_call = %v; want [6] and a next_call", got, env["next_call"])
			}
			for range 10 {
				if err := c.SignalWorkflow(ctx, "order-signaled-newest", "", "note", nil); err != nil {
					t.Fatal(err)
				}
			}
			events, _ := pageThrough(t, next["name"].(string), next["arguments"].(map[string]any))
			if got := ids(events); !slices.Equal(got, []float64{5, 4, 3}) {
				t.Errorf("event IDs after the first call = %v, want [5 4 3]: each event once, newest first, none that arrived later", got)
			}
		})

		first := callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "limit": 1})
		continuation := first["next_call"].(map[string]any)["arguments"].(map[string]any)["continuation"]
		second := callTool(t, "get_workflow_history", first["next_call"].(map[string]any)["arguments"].(map[string]any))
		secondContinuation := second["next_call"].(map[string]any)["arguments"].(map[string]any)["continuation"].(string)
		damaged := secondContinuation[:len(secondContinuation)-4]
		windowed := callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "time_range": map[string]any{"before": "2999-01-01T00:00:00Z"}, "limit": 1})
		search := callTool(t, "search_workflows", map[string]any{"target": "dev", "query": pagesQuery, "page_size": 2})
		const invalid = "continuation is not one that get_workflow_history returned for these arguments; call get_workflow_history again without it"
		errorTests := []struct {
			name    string
			args    map[string]any
			code    string
			message string
		}{
			{"unknown event types", map[string]any{"event_types": []any{"Nope", "ActivityTaskFailed", "failure", "Unspecified"}}, "invalid_argument",
				`these event_types are neither event types nor categories: "Nope", "failure", "Unspecified"; give event types as get_workflow_history returns them in event_type, such as ActivityTaskFailed, or the category failures`},
			{"event range that ends before it starts", map[string]any{"event_range": map[string]any{"first": 5, "last": 4}}, "invalid_argument", "event_range: last must not be less than first"},
			{"time without an offset", map[string]any{"time_range": map[string]any{"after": "2026-01-02T15:04:05"}}, "invalid_argument", "time_range: after and before must be RFC 3339 timestamps, such as 2026-01-02T15:04:05Z"},
			{"time range that ends before it starts", map[string]any{"time_range": map[string]any{"after": "2026-01-02T15:04:05Z", "before": "2026-01-02T16:04:04+01:00"}}, "invalid_argument", "time_range: before must not be earlier than after"},
			{"continuation for another workflow", map[string]any{"workflow_id": "order-completed", "continuation": continuation}, "continuation_invalid", invalid},
			{"continuation for another filter", map[string]any{"run_id": failed.GetRunID(), "event_types": []any{"failures"}, "continuation": continuation}, "continuation_invalid", invalid},
			{"continuation for another time range", map[string]any{"time_range": map[string]any{"before": "2998-01-01T00:00:00Z"}, "continuation": windowed["next_call"].(map[string]any)["arguments"].(map[string]any)["continuation"]}, "continuation_invalid", invalid},
			{"continuation from search_workflows", map[string]any{"continuation": search["next_call"].(map[string]any)["arguments"].(map[string]any)["continuation"]}, "continuation_invalid", invalid},
			{"damaged page token", map[string]any{"continuation": damaged}, "continuation_invalid", invalid},
			{"unknown workflow", map[string]any{"workflow_id": "order-0"}, "not_found", ""},
			{"empty workflow_id", map[string]any{"workflow_id": ""}, "invalid_argument", "workflow_id is required"},
		}
		for _, tt := range errorTests {
			t.Run(tt.name, func(t *testing.T) {
				args := map[string]any{"target": "dev", "workflow_id": "order-88231"}
				maps.Copy(args, tt.args)
				got := callToolError(t, "get_workflow_history", args)
				if msg, _ := got["message"].(string); got["code"] != tt.code || msg == "" || tt.message != "" && msg != tt.message {
					t.Errorf("error = %#v, want code %s and message %q", got, tt.code, tt.message)
				}
			})
		}
	})

	t.Run("get_task_queues", func(t *testing.T) {
		tooLong := strings.Repeat("q", 1001)
		env, calls := callCounted(t, "get_task_queues", map[string]any{"target": "local", "task_queues": []any{fixture.TaskQueue, tooLong, "never-used"}})
		queues := taskQueues(env)
		if env["target"] != "dev" || env["complete"] != true || env["next_call"] != nil || len(queues) != 3 || calls != 7 {
			t.Fatalf("envelope = %#v, temporal_calls = %v; want target dev, complete, no next_call, three task queues and seven calls", env, calls)
		}
		polled, invalid, unused := queues[0], queues[1], queues[2]
		for _, typ := range []string{"workflow", "activity", "nexus"} {
			s := section(polled, typ)
			if observed, _ := s["observed_at"].(string); !strings.HasSuffix(observed, "Z") || s["backlog_count"] == nil || s["add_rate"] == nil || s["dispatch_rate"] == nil || s["poller_count"] != float64(len(s["pollers"].([]any))) {
				t.Errorf("%s section = %#v, want observed_at in UTC, a backlog_count, an add_rate, a dispatch_rate and every poller", typ, s)
			}
			if wantPollers := typ != "nexus"; (len(identities(s)) > 0) != wantPollers {
				t.Errorf("%s pollers = %v, want some: %v", typ, identities(s), wantPollers)
			}
			if s := section(unused, typ); len(identities(s)) != 0 || s["backlog_count"] != 0.0 {
				t.Errorf("%s section of an unused task queue = %#v, want no pollers and no backlog", typ, s)
			}
		}
		if polled["task_queue"] != fixture.TaskQueue || polled["error"] != nil || unused["task_queue"] != "never-used" || unused["error"] != nil {
			t.Errorf("task queues = %v and %v, want %s and never-used with no error", polled["task_queue"], unused["task_queue"], fixture.TaskQueue)
		}
		got, _ := invalid["error"].(map[string]any)
		if invalid["task_queue"] != tooLong || invalid["workflow"] != nil || invalid["activity"] != nil || invalid["nexus"] != nil || got["code"] != "invalid_argument" || got["retryable"] != false || got["message"] == "" {
			t.Errorf("entry for a name that is too long = %#v, want no sections and an invalid_argument error", invalid)
		}

		env, calls = callCounted(t, "get_task_queues", map[string]any{"target": "dev", "task_queues": []any{fixture.TaskQueue, fixture.TaskQueue}, "types": []any{"activity"}})
		queues = taskQueues(env)
		for _, q := range queues {
			if q["task_queue"] != fixture.TaskQueue || section(q, "activity") == nil || section(q, "workflow") != nil || section(q, "nexus") != nil {
				t.Errorf("entry = %#v, want only the activity section of %s", q, fixture.TaskQueue)
			}
		}
		if len(queues) != 2 || calls != 2 {
			t.Errorf("%d entries, temporal_calls = %v; want an entry for each name given, from a call each", len(queues), calls)
		}

		t.Run("unreachable target", func(t *testing.T) {
			records.Reset()
			if got := callToolError(t, "get_task_queues", map[string]any{"target": "down", "task_queues": []any{fixture.TaskQueue}}); got["code"] != "temporal_unavailable" || got["retryable"] != true || got["message"] != "task_queues[0]: could not connect to the Temporal server" {
				t.Errorf("error = %#v, want a retryable temporal_unavailable error naming task_queues[0]", got)
			}
			// Reading stops at the task queue's first type, so temporal_calls counts only that call's attempts.
			if calls := temporalCalls(t); calls != float64(1+len(retryDelays)) {
				t.Errorf("temporal_calls = %v, want %d", calls, 1+len(retryDelays))
			}
		})
	})

	t.Run("non-determinism population", func(t *testing.T) {
		v1 := fixture.NewFulfillmentWorker(c, 1)
		if err := v1.Start(); err != nil {
			t.Fatal(err)
		}
		shippingBranch := map[string]bool{"nde-affected": true, "nde-clean": false, "nde-unexposed": true}
		for id, branch := range shippingBranch {
			if _, err := fixture.StartFulfillment(ctx, c, id, branch); err != nil {
				t.Fatal(err)
			}
		}
		for id := range shippingBranch {
			waitForDescribe(ctx, t, c, id, id+"'s first workflow task", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
				return desc.GetPendingWorkflowTask() == nil && desc.GetWorkflowExecutionInfo().GetHistoryLength() >= 4
			})
		}
		v1.Stop()
		v2 := fixture.NewFulfillmentWorker(c, 2)
		if err := v2.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v2.Stop)
		for _, id := range []string{"nde-affected", "nde-clean"} {
			if err := c.SignalWorkflow(ctx, id, "", "deployment_probe", nil); err != nil {
				t.Fatal(err)
			}
		}
		waitForDescribe(ctx, t, c, "nde-affected", "a retry of the failed workflow task", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
			return desc.GetPendingWorkflowTask().GetAttempt() >= 2
		})
		waitForDescribe(ctx, t, c, "nde-clean", "the probe's workflow task", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
			return desc.GetPendingWorkflowTask() == nil && desc.GetWorkflowExecutionInfo().GetHistoryLength() >= 8
		})

		failures := func(t *testing.T, id string) []map[string]any {
			t.Helper()
			env := callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": id, "event_types": []any{"failures"}})
			if env["complete"] != true {
				t.Errorf("%s: complete = false, want true", id)
			}
			return historyEvents(env)
		}
		affected := failures(t, "nde-affected")
		if got := typesOf(affected); !slices.Equal(got, []string{"WorkflowTaskFailed"}) {
			t.Fatalf("nde-affected failures = %v, want one WorkflowTaskFailed: later attempts are not recorded", got)
		}
		a := attributes(affected[0])
		if a["cause"] != "NonDeterministicError" {
			t.Errorf("WorkflowTaskFailed attributes = %#v, want cause NonDeterministicError", a)
		}
		newest := historyEvents(callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "nde-affected", "event_types": []any{"failures"}, "order": "newest_first", "limit": 1}))
		if len(newest) != 1 || newest[0]["event_id"] != affected[0]["event_id"] {
			t.Errorf("newest failure = %#v, want event %v", newest, affected[0]["event_id"])
		}
		for _, id := range []string{"nde-clean", "nde-unexposed"} {
			if got := failures(t, id); len(got) != 0 {
				t.Errorf("%s failures = %v, want none", id, typesOf(got))
			}
		}
	})

	t.Run("stuck workflow", func(t *testing.T) {
		w := fixture.NewStuckWorker(c)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Stop)
		if err := fixture.StartStuckLedger(ctx, c); err != nil {
			t.Fatal(err)
		}
		waitForBacklog(t, fixture.LedgerTaskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, fixture.StuckLedgerActivities)
		ledger := taskQueues(callTool(t, "get_task_queues", map[string]any{"target": "dev", "task_queues": []any{fixture.LedgerTaskQueue}}))[0]
		if got := identities(section(ledger, "workflow")); !slices.Contains(got, fixture.StuckWorkerIdentity) {
			t.Errorf("workflow pollers = %v, want %s among them", got, fixture.StuckWorkerIdentity)
		}
		activities := section(ledger, "activity")
		age, err := strconv.ParseFloat(strings.TrimSuffix(fmt.Sprint(activities["backlog_age"]), "s"), 64)
		if len(identities(activities)) != 0 || activities["backlog_count"] != float64(fixture.StuckLedgerActivities) || err != nil || age <= 0 {
			t.Errorf("activity section = %#v, want no pollers and a backlog of %d with an age", activities, fixture.StuckLedgerActivities)
		}
		if got := identities(section(ledger, "nexus")); len(got) != 0 {
			t.Errorf("nexus pollers = %v, want none", got)
		}

		env := callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": fixture.StuckLedgerWorkflowID, "order": "newest_first", "limit": 3})
		events := historyEvents(env)
		if got := typesOf(events); !slices.Equal(got, []string{"ActivityTaskScheduled", "ActivityTaskScheduled", "ActivityTaskScheduled"}) || env["next_call"] == nil {
			t.Fatalf("newest events = %v, next_call = %v; want three ActivityTaskScheduled and a next_call", got, env["next_call"])
		}
		for _, e := range events {
			if a := attributes(e); a["activity_type"].(map[string]any)["name"] != "FetchLedgerBatch" || a["task_queue"].(map[string]any)["name"] != fixture.LedgerTaskQueue {
				t.Errorf("event %v attributes = %#v, want a FetchLedgerBatch activity on %s", e["event_id"], a, fixture.LedgerTaskQueue)
			}
		}
	})

	t.Run("incident window", func(t *testing.T) {
		w := fixture.NewIncidentWorker(c)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Stop)
		start := func(id string, entry fixture.LedgerEntry) client.WorkflowRun {
			t.Helper()
			run, err := fixture.StartLedgerEntry(ctx, c, id, entry)
			if err != nil {
				t.Fatal(err)
			}
			return run
		}
		start("ledger-payments-before", fixture.LedgerEntry{Domain: "payments"})
		windowStart := time.Now().UTC()
		recovered := start("ledger-payments-recovered", fixture.LedgerEntry{Domain: "payments"})
		rejected := start("ledger-payments-rejected", fixture.LedgerEntry{Domain: "payments", Terminal: true})
		start("ledger-core", fixture.LedgerEntry{Domain: "core"})
		windowEnd := time.Now().UTC()
		waitForBacklog(t, fixture.PaymentsTaskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, 3)

		payments := func() map[string]any {
			return section(taskQueues(callTool(t, "get_task_queues", map[string]any{"target": "dev", "task_queues": []any{fixture.PaymentsTaskQueue}, "types": []any{"activity"}}))[0], "activity")
		}
		if s := payments(); len(identities(s)) != 0 || s["backlog_count"] != 3.0 {
			t.Errorf("payments activity section during the incident = %#v, want no pollers and a backlog of 3", s)
		}

		query := fmt.Sprintf("StartTime BETWEEN '%s' AND '%s' AND Domain = 'payments'", windowStart.Format(time.RFC3339Nano), windowEnd.Format(time.RFC3339Nano))
		waitUntil(ctx, t, "Visibility to show the incident's runs", func() bool {
			n, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Query: query})
			if err != nil {
				t.Fatal(err)
			}
			return n.GetCount() == 2
		})
		found := []string{}
		for _, row := range callTool(t, "search_workflows", map[string]any{"target": "dev", "query": query})["result"].(map[string]any)["workflows"].([]any) {
			found = append(found, row.(map[string]any)["workflow_id"].(string))
		}
		if slices.Sort(found); !slices.Equal(found, []string{"ledger-payments-recovered", "ledger-payments-rejected"}) {
			t.Errorf("payments runs started in the window = %v, want the recovered and rejected ones", found)
		}

		recoveryStart := time.Now().UTC()
		recovery := fixture.NewRecoveryWorker(c)
		if err := recovery.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(recovery.Stop)
		if err := recovered.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if err := rejected.Get(ctx, nil); err == nil {
			t.Fatal("ledger-payments-rejected completed, want it to fail")
		}
		waitForBacklog(t, fixture.PaymentsTaskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, 0)
		if s := payments(); !slices.Contains(identities(s), fixture.RecoveryWorkerIdentity) || s["backlog_count"] != 0.0 {
			t.Errorf("payments activity section after recovery = %#v, want %s polling and no backlog", s, fixture.RecoveryWorkerIdentity)
		}

		events := historyEvents(callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "ledger-payments-recovered", "event_types": []any{"ActivityTaskScheduled", "ActivityTaskStarted"}}))
		if got := typesOf(events); !slices.Equal(got, []string{"ActivityTaskScheduled", "ActivityTaskStarted"}) {
			t.Fatalf("activity events = %v, want ActivityTaskScheduled and ActivityTaskStarted", got)
		}
		scheduledAt, _ := time.Parse(time.RFC3339Nano, events[0]["event_time"].(string))
		startedAt, _ := time.Parse(time.RFC3339Nano, events[1]["event_time"].(string))
		started := attributes(events[1])
		if msg, _ := started["last_failure"].(map[string]any)["message"].(string); started["attempt"] != 2.0 || !strings.Contains(msg, "LedgerServiceUnavailable") {
			t.Errorf("ActivityTaskStarted attributes = %#v, want attempt 2 after a LedgerServiceUnavailable failure", started)
		}
		if !scheduledAt.Before(recoveryStart) || !startedAt.After(recoveryStart) {
			t.Errorf("activity scheduled at %v and started at %v, want scheduled during the incident and started after recovery began at %v", scheduledAt, startedAt, recoveryStart)
		}

		events = historyEvents(callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "ledger-payments-rejected", "event_types": []any{"failures"}}))
		if got := typesOf(events); !slices.Equal(got, []string{"ActivityTaskFailed", "WorkflowExecutionFailed"}) {
			t.Fatalf("failures = %v, want ActivityTaskFailed and WorkflowExecutionFailed", got)
		}
		if got := attributes(events[0])["failure"].(map[string]any)["application"]; !reflect.DeepEqual(got, map[string]any{"type": "LedgerWriteRejected", "non_retryable": true, "next_retry_delay": nil, "category": "Unspecified"}) {
			t.Errorf("ActivityTaskFailed application failure = %#v, want the non-retryable LedgerWriteRejected", got)
		}
	})

	t.Run("get_workflow_history_summary", func(t *testing.T) {
		if _, err := c.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{Spec: &nexuspb.EndpointSpec{
			Name:   "summarized",
			Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: "default", TaskQueue: "summarized"}}},
		}}); err != nil {
			t.Fatal(err)
		}
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "summarized", TaskQueue: "summarized"}, summarized)
		if err != nil {
			t.Fatal(err)
		}
		names := []string{"repeated"}
		for i := range 55 {
			names = append(names, fmt.Sprintf("note-%d", i))
		}
		for _, name := range append(names, "repeated", "repeated") {
			if err := c.SignalWorkflow(ctx, "summarized", "", name, "secret-signal"); err != nil {
				t.Fatal(err)
			}
		}
		summarize := func(t *testing.T, args map[string]any) map[string]any {
			t.Helper()
			env := callTool(t, "get_workflow_history_summary", args)
			b, err := json.Marshal(env)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range []string{`"handling"`, "secret", "catalog_should_fail"} {
				if strings.Contains(string(b), s) {
					t.Errorf("summary %s contains %s, want no payloads", b, s)
				}
			}
			if cut := regexp.MustCompile(`"omitted":[1-9]`).Match(b); env["complete"] != !cut || env["next_call"] != nil {
				t.Errorf("complete = %v, next_call = %v; want complete %v, false exactly when a list is cut, and no next_call", env["complete"], env["next_call"], !cut)
			}
			return env["result"].(map[string]any)
		}
		waitUntil(ctx, t, "the timer to start", func() bool {
			return summarize(t, map[string]any{"target": "dev", "workflow_id": "summarized"})["timers"].(map[string]any)["started"] == 1.0
		})
		approve := func(updateID string, ok bool, stage client.WorkflowUpdateStage) client.WorkflowUpdateHandle {
			handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: "summarized", UpdateID: updateID, UpdateName: "approve", Args: []any{ok}, WaitForStage: stage})
			if err != nil {
				t.Fatal(err)
			}
			return handle
		}
		approve("approved", true, client.WorkflowUpdateStageCompleted)
		held := approve("held", false, client.WorkflowUpdateStageAccepted)
		approve("denied", false, client.WorkflowUpdateStageCompleted)
		_ = held.Get(ctx, nil)
		history := func(t *testing.T, workflowID string) map[enumspb.EventType][]*historypb.HistoryEvent {
			t.Helper()
			events := map[enumspb.EventType][]*historypb.HistoryEvent{}
			for it := c.GetWorkflowHistory(ctx, workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT); it.HasNext(); {
				e, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				events[e.GetEventType()] = append(events[e.GetEventType()], e)
			}
			return events
		}
		id := func(e *historypb.HistoryEvent) float64 { return float64(e.GetEventId()) }
		at := func(e *historypb.HistoryEvent) string { return e.GetEventTime().AsTime().Format(time.RFC3339Nano) }
		list := func(items ...any) map[string]any {
			return map[string]any{"items": append([]any{}, items...), "omitted": 0.0, "next_call": nil}
		}
		activity := func(typ string, scheduled, last *historypb.HistoryEvent, counts map[string]any) map[string]any {
			a := map[string]any{"type": typ, "scheduled": 1.0, "completed": 0.0, "failed": 0.0, "timed_out": 0.0, "canceled": 0.0, "open": 0.0, "max_attempt": 1.0, "last_failure": nil, "first_event_id": id(scheduled), "last_event_id": id(last)}
			maps.Copy(a, counts)
			return a
		}
		child := func(typ string, counts map[string]any) map[string]any {
			g := map[string]any{"type": typ, "initiated": 1.0, "start_failed": 0.0, "started": 1.0, "completed": 0.0, "failed": 0.0, "timed_out": 0.0, "canceled": 0.0, "terminated": 0.0, "open": 0.0}
			maps.Copy(g, counts)
			return g
		}
		check := func(t *testing.T, got, want map[string]any) {
			t.Helper()
			for k, v := range want {
				if !reflect.DeepEqual(got[k], v) {
					t.Errorf("%s = %#v\nwant %#v", k, got[k], v)
				}
			}
		}
		wantUpdates := func(h map[enumspb.EventType][]*historypb.HistoryEvent, message string, unavailable any) map[string]any {
			completed := h[enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED]
			failedUpdate := func(updateID string, e *historypb.HistoryEvent) map[string]any {
				return map[string]any{"name": "approve", "update_id": updateID, "message": message, "event_id": id(e), "message_unavailable": unavailable}
			}
			return map[string]any{
				"names":        list(map[string]any{"name": "approve", "accepted": 3.0, "completed": 1.0, "failed": 2.0}),
				"unsuccessful": list(failedUpdate("held", completed[2]), failedUpdate("denied", completed[1])),
			}
		}

		t.Run("running", func(t *testing.T) {
			h := history(t, "summarized")
			got := summarize(t, map[string]any{"target": "local", "workflow_id": "summarized"})
			failedOperations := h[enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED]
			unsuccessfulOperations := []any{}
			for i, input := range []string{"late", "early"} {
				handler, err := c.DescribeWorkflowExecution(ctx, "summarized-rejected-"+input, "")
				if err != nil {
					t.Fatal(err)
				}
				unsuccessfulOperations = append(unsuccessfulOperations, map[string]any{"endpoint": "summarized", "service": "summarized", "operation": "reject", "outcome": "failed", "event_id": id(failedOperations[len(failedOperations)-1-i]), "links": []any{map[string]any{"workflow_event": map[string]any{
					"namespace": "default", "workflow_id": "summarized-rejected-" + input, "run_id": handler.GetWorkflowExecutionInfo().GetExecution().GetRunId(),
					"event_ref": map[string]any{"event_id": 1.0, "event_type": "WorkflowExecutionStarted"},
				}}}})
			}
			signaled := h[enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED]
			var last *historypb.HistoryEvent
			for events := range maps.Values(h) {
				if l := events[len(events)-1]; last == nil || l.GetEventId() > last.GetEventId() {
					last = l
				}
			}
			timer := h[enumspb.EVENT_TYPE_TIMER_STARTED][0]
			failedChild := h[enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED][0]
			failedActivity := h[enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED][0]
			wantActivities := func(message string, unavailable any) map[string]any {
				return list(activity("rejectEntry", h[enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED][0], failedActivity, map[string]any{
					"failed": 1.0, "last_failure": map[string]any{"message": message, "event_id": id(failedActivity), "message_unavailable": unavailable},
				}))
			}
			markers := h[enumspb.EVENT_TYPE_MARKER_RECORDED]
			wantMarkers := func(message string, unavailable any) map[string]any {
				return map[string]any{
					"names":        list(map[string]any{"name": "LocalActivity", "count": 2.0, "failed": 1.0, "last_event_id": id(markers[1])}),
					"unsuccessful": list(map[string]any{"name": "LocalActivity", "message": message, "event_id": id(markers[0]), "message_unavailable": unavailable}),
				}
			}
			check(t, got, map[string]any{
				"workflow_id": "summarized",
				"run_id":      run.GetRunID(),
				"activities":  wantActivities("entry rejected", nil),
				"markers":     wantMarkers("entry rejected", nil),
				"child_workflows": map[string]any{
					"types": list(child("waitForSignal", map[string]any{"completed": 1.0}), child("rejectWithDetails", map[string]any{"failed": 1.0})),
					"unsuccessful": list(map[string]any{
						"workflow_id": "summarized-child", "run_id": failedChild.GetChildWorkflowExecutionFailedEventAttributes().GetWorkflowExecution().GetRunId(), "outcome": "failed", "event_id": id(failedChild),
					}),
				},
				"nexus_operations": map[string]any{
					"operations":   list(map[string]any{"endpoint": "summarized", "service": "summarized", "operation": "reject", "scheduled": 2.0, "started": 2.0, "completed": 0.0, "failed": 2.0, "canceled": 0.0, "timed_out": 0.0, "open": 0.0}),
					"unsuccessful": list(unsuccessfulOperations...),
				},
				"signals_sent": list(
					map[string]any{"name": "release", "initiated": 2.0, "signaled": 2.0, "failed": 0.0},
					map[string]any{"name": "ping", "initiated": 1.0, "signaled": 0.0, "failed": 1.0},
				),
				"updates": wantUpdates(h, "not approved", nil),
				"timers": map[string]any{"started": 1.0, "fired": 0.0, "canceled": 0.0, "open": list(map[string]any{
					"timer_id": timer.GetTimerStartedEventAttributes().GetTimerId(), "fires_at": timer.GetEventTime().AsTime().Add(time.Hour).Format(time.RFC3339Nano), "event_id": id(timer),
				})},
				"workflow_tasks": map[string]any{"completed": float64(len(h[enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED])), "failed": 0.0, "failed_by_cause": map[string]any{}, "timed_out": 0.0, "last_failure": nil},
				"close":          nil,
				"coverage": map[string]any{
					"events_read": id(last), "first_event_id": 1.0, "first_event_time": at(h[enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED][0]),
					"last_event_id": id(last), "last_event_time": at(last), "previous_run_id": nil,
				},
			})

			received := got["signals_received"].(map[string]any)
			items := received["items"].([]any)
			wantNext := map[string]any{"name": "get_workflow_history", "arguments": map[string]any{"target": "dev", "workflow_id": "summarized", "run_id": run.GetRunID(), "event_types": []any{"WorkflowExecutionSignaled"}}}
			if first := map[string]any{"name": "repeated", "count": 3.0, "last_event_id": id(signaled[len(signaled)-1])}; len(items) != maxListItems || received["omitted"] != float64(len(names)-maxListItems) ||
				!reflect.DeepEqual(items[0], first) || !reflect.DeepEqual(received["next_call"], wantNext) {
				t.Fatalf("signals_received = %d items starting %#v, omitted %v, next_call %#v; want %d starting %#v, omitted %d, next_call %#v", len(items), items[0], received["omitted"], received["next_call"], maxListItems, first, len(names)-maxListItems, wantNext)
			}
			events, _ := pageThrough(t, "get_workflow_history", wantNext["arguments"].(map[string]any))
			listed := []string{}
			for _, e := range events {
				listed = append(listed, attributes(e)["signal_name"].(string))
			}
			if slices.Sort(listed); !slices.Equal(slices.Compact(listed), slices.Sorted(slices.Values(names))) {
				t.Errorf("signal names from next_call = %v, want %v", listed, names)
			}

			for target, reason := range map[string]string{"dev-omit": "payload_handling", "dev-passthrough": "payload_handling", "dev-unauthorized": "decode_failed", "dev-unredacted": "redaction_failed", "dev-redacted": "redacted"} {
				t.Run(target, func(t *testing.T) {
					check(t, summarize(t, map[string]any{"target": target, "workflow_id": "summarized"}), map[string]any{
						"activities": wantActivities("Encoded failure", reason),
						"markers":    wantMarkers("Encoded failure", reason),
						"updates":    wantUpdates(h, "Encoded failure", reason),
					})
					marker := historyEvents(callTool(t, "get_workflow_history", map[string]any{"target": target, "workflow_id": "summarized", "order": "newest_first", "event_range": map[string]any{"first": id(markers[0]), "last": id(markers[0])}}))[0]
					if f := attributes(marker)["failure"].(map[string]any); f["message"] != "Encoded failure" || f["stack_trace"] != "" {
						t.Errorf("local activity marker's failure has message %#v and stack_trace %#v, want Encoded failure and an empty stack_trace", f["message"], f["stack_trace"])
					}
				})
			}
		})

		t.Run("closed", func(t *testing.T) {
			h := history(t, "order-88231")
			enrich, failed := h[enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED][1], h[enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED][0]
			closed := h[enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED][0]
			check(t, summarize(t, map[string]any{"target": "dev", "workflow_id": "order-88231"}), map[string]any{
				"activities": list(
					activity("enrich_product", enrich, failed, map[string]any{"failed": 1.0, "max_attempt": 3.0, "last_failure": map[string]any{"message": "503 Service Unavailable from catalog service", "event_id": id(failed), "message_unavailable": nil}}),
					activity("authorize_payment", h[enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED][0], h[enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED][0], map[string]any{"completed": 1.0}),
				),
				"close": map[string]any{"event_type": "WorkflowExecutionFailed", "event_time": at(closed), "event_id": id(closed)},
			})

			h = history(t, "ledger-payments-recovered")
			started := h[enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED][0]
			check(t, summarize(t, map[string]any{"target": "dev", "workflow_id": "ledger-payments-recovered"}), map[string]any{
				"activities": list(activity("ProcessLedgerEntry", h[enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED][0], h[enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED][0], map[string]any{
					"completed": 1.0, "max_attempt": 2.0, "last_failure": map[string]any{"message": "LedgerServiceUnavailable: recovery still in progress", "event_id": id(started), "message_unavailable": nil},
				})),
			})

			if got := summarize(t, map[string]any{"target": "dev", "workflow_id": "continue-once"}); got["run_id"] != latestRunID || got["coverage"].(map[string]any)["previous_run_id"] != firstRunID {
				t.Errorf("latest run: run_id = %v, coverage = %#v; want run %s continued from %s", got["run_id"], got["coverage"], latestRunID, firstRunID)
			}
		})

		t.Run("open activities and children", func(t *testing.T) {
			h := history(t, "order-running")
			check(t, summarize(t, map[string]any{"target": "dev", "workflow_id": "order-running"}), map[string]any{
				"activities": list(
					activity("enrich_product", h[enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED][1], h[enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED][1], map[string]any{"open": 1.0, "max_attempt": 0.0}),
					activity("authorize_payment", h[enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED][0], h[enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED][0], map[string]any{"completed": 1.0}),
				),
			})
			check(t, summarize(t, map[string]any{"target": "dev", "workflow_id": "order-parent"}), map[string]any{
				"child_workflows": map[string]any{"types": list(child("waitForSignal", map[string]any{"open": 1.0})), "unsuccessful": list()},
			})

			canceling, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "summarized-cancel-requested", TaskQueue: "summarized"}, cancelHeartbeating)
			if err != nil {
				t.Fatal(err)
			}
			waitForDescribe(ctx, t, c, "summarized-cancel-requested", "the activity heartbeat to be recorded", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
				pa := desc.GetPendingActivities()
				return len(pa) == 1 && len(pa[0].GetHeartbeatDetails().GetPayloads()) > 0
			})
			if err := c.SignalWorkflow(ctx, "summarized-cancel-requested", "", "cancel", nil); err != nil {
				t.Fatal(err)
			}
			if err := canceling.Get(ctx, nil); err != nil {
				t.Fatal(err)
			}
			h = history(t, "summarized-cancel-requested")
			check(t, summarize(t, map[string]any{"target": "dev", "workflow_id": "summarized-cancel-requested"}), map[string]any{
				"activities": list(activity("heartbeatThenWait", h[enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED][0], h[enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED][0], map[string]any{"open": 1.0, "max_attempt": 0.0})),
			})
		})

		t.Run("failed workflow tasks", func(t *testing.T) {
			wtFailed := history(t, "nde-affected")[enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED][0]
			check(t, summarize(t, map[string]any{"target": "dev", "workflow_id": "nde-affected"}), map[string]any{
				"workflow_tasks": map[string]any{"completed": 1.0, "failed": 1.0, "failed_by_cause": map[string]any{"NonDeterministicError": 1.0}, "timed_out": 0.0, "last_failure": map[string]any{
					"cause": "NonDeterministicError", "message": wtFailed.GetWorkflowTaskFailedEventAttributes().GetFailure().GetMessage(), "event_id": id(wtFailed), "message_unavailable": nil,
				}},
			})
		})

		t.Run("reset", func(t *testing.T) {
			timer := history(t, "summarized")[enumspb.EVENT_TYPE_TIMER_STARTED][0]
			reset, err := c.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
				Namespace:                 "default",
				WorkflowExecution:         &commonpb.WorkflowExecution{WorkflowId: "summarized", RunId: run.GetRunID()},
				Reason:                    "reapply the approve updates",
				WorkflowTaskFinishEventId: timer.GetTimerStartedEventAttributes().GetWorkflowTaskCompletedEventId(),
				RequestId:                 "summarized-reset",
			})
			if err != nil {
				t.Fatal(err)
			}
			waitUntil(ctx, t, "the reapplied updates to complete", func() bool {
				return len(history(t, "summarized")[enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED]) == 3
			})
			check(t, summarize(t, map[string]any{"target": "dev", "workflow_id": "summarized"}), map[string]any{
				"run_id":  reset.GetRunId(),
				"updates": wantUpdates(history(t, "summarized"), "not approved", nil),
			})
			check(t, summarize(t, map[string]any{"target": "dev", "workflow_id": "summarized", "run_id": run.GetRunID()}), map[string]any{
				"timers": map[string]any{"started": 1.0, "fired": 0.0, "canceled": 0.0, "open": list()},
			})
		})

		if got := callToolError(t, "get_workflow_history_summary", map[string]any{"target": "dev", "workflow_id": ""}); got["code"] != "invalid_argument" {
			t.Errorf("empty workflow_id: error = %#v, want code invalid_argument", got)
		}
	})

	t.Run("query_workflow", func(t *testing.T) {
		greet := map[string]any{"target": "dev", "workflow_id": "order-child", "run_id": child.GetRunId(), "query_type": "greeting", "input": []any{"hello", "Ada"}}
		if got, want := callTool(t, "query_workflow", greet), map[string]any{"target": "dev", "result": []any{decoded("hello, Ada")}, "complete": true, "next_call": nil}; !reflect.DeepEqual(got, want) {
			t.Errorf("greeting on dev = %#v, want %#v", got, want)
		}
		greet["target"] = "dev-omit"
		omitted := map[string]any{"handling": "omitted", "reason": "payload_handling", "encoding": "binary/zlib", "size_bytes": float64(len(encode(t, "hello, Ada").GetData()))}
		if got := callTool(t, "query_workflow", greet)["result"]; !reflect.DeepEqual(got, []any{omitted}) {
			t.Errorf("greeting on dev-omit: result = %#v, want %#v", got, []any{omitted})
		}
		trace, _ := callTool(t, "query_workflow", map[string]any{"target": "dev", "workflow_id": "order-child", "query_type": "__stack_trace"})["result"].([]any)
		if len(trace) != 1 || !strings.HasPrefix(fmt.Sprint(trace[0].(map[string]any)["value"]), "coroutine root [blocked on release.Receive]:\n") {
			t.Errorf("__stack_trace result = %#v, want waitForSignal blocked on release", trace)
		}

		start("query-paused", nil, waitForSignal)
		if _, err := c.WorkflowService().PauseWorkflowExecution(ctx, &workflowservice.PauseWorkflowExecutionRequest{Namespace: "default", WorkflowId: "query-paused", RequestId: "query-paused"}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "query-encoded", TaskQueue: "summarized"}, waitForSignal); err != nil {
			t.Fatal(err)
		}
		// While the run has a pending workflow task, Go workers send a failed query's message with no encoded copy.
		waitForDescribe(ctx, t, c, "query-encoded", "the first workflow task to complete", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
			return desc.GetPendingWorkflowTask() == nil
		})
		// A deadline shorter than callTimeout ends the wait for a worker sooner.
		shortDeadline := connect(t, configPath, t.Output(), func(s *toolServer) {
			s.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
				return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
					ctx, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					return next(ctx, method, req)
				}
			})
		})
		encodedFailure := map[string]any{"code": "invalid_argument", "message": "Encoded failure", "retryable": false}
		// Without input, greeting fails, and only the worker's plain message adds "(type: MissingName, retryable: true)".
		missingName := map[string]any{"code": "invalid_argument", "message": "greeting needs a name", "retryable": false}
		for _, tt := range []struct {
			session                       *mcp.ClientSession
			target, workflowID, queryType string
			want                          map[string]any
		}{
			{session, "dev-omit", "order-child", "no_such_query", map[string]any{"code": "invalid_argument", "message": "unknown queryType no_such_query. KnownQueryTypes=[__stack_trace __open_sessions __temporal_workflow_metadata greeting]", "retryable": false}},
			{session, "dev", "query-encoded", "greeting", missingName},
			{session, "dev-omit", "query-encoded", "greeting", encodedFailure},
			{session, "dev-passthrough", "query-encoded", "greeting", encodedFailure},
			{session, "dev-unauthorized", "query-encoded", "greeting", encodedFailure},
			{session, "dev-unredacted", "query-encoded", "greeting", encodedFailure},
			{session, "dev-redacted", "query-encoded", "greeting", encodedFailure},
			{session, "dev", "query-paused", "__stack_trace", map[string]any{"code": "failed_precondition", "message": "the Temporal server rejected the query because the workflow run's status is Paused", "retryable": false}},
			{shortDeadline, "dev", "order-unpolled", "__stack_trace", map[string]any{"code": "timeout", "message": "timed out waiting for the Temporal server", "retryable": true}},
		} {
			res, err := tt.session.CallTool(ctx, &mcp.CallToolParams{Name: "query_workflow", Arguments: map[string]any{"target": tt.target, "workflow_id": tt.workflowID, "query_type": tt.queryType}})
			if err != nil {
				t.Fatal(err)
			}
			if got := errorContent(t, res); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("%s on %s at %s: error = %#v, want %#v", tt.queryType, tt.workflowID, tt.target, got, tt.want)
			}
		}
	})

	t.Run("list_startable_workflows", func(t *testing.T) {
		if got, want := callTool(t, "list_startable_workflows", map[string]any{"target": "dev-omit"}), map[string]any{
			"target": "dev-omit",
			"result": map[string]any{"workflows": []any{
				map[string]any{"type": "OrderWorkflow", "task_queue": "start-unpolled", "description": "Authorizes payment for an order.", "input_schema": []any{
					map[string]any{"type": "object", "required": []any{"order_id"}, "properties": map[string]any{"order_id": map[string]any{"type": "string"}}},
					map[string]any{},
				}},
				map[string]any{"type": "waitForSignal", "task_queue": fixture.TaskQueue, "description": nil, "input_schema": nil},
			}},
			"complete":  true,
			"next_call": nil,
		}; !reflect.DeepEqual(got, want) {
			t.Errorf("dev-omit: structuredContent = %#v\nwant %#v", got, want)
		}
		if got := callTool(t, "list_startable_workflows", map[string]any{"target": "local"}); got["target"] != "dev" || !reflect.DeepEqual(got["result"], map[string]any{"workflows": []any{}}) {
			t.Errorf("local: structuredContent = %#v, want target dev and no workflows", got)
		}
	})

	t.Run("start_workflow", func(t *testing.T) {
		startedEvent := func(t *testing.T, id, runID string) *historypb.WorkflowExecutionStartedEventAttributes {
			t.Helper()
			e, err := c.GetWorkflowHistory(ctx, id, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
			if err != nil {
				t.Fatal(err)
			}
			return e.GetWorkflowExecutionStartedEventAttributes()
		}
		startRun := func(t *testing.T, args map[string]any) string {
			t.Helper()
			result := callTool(t, "start_workflow", args)["result"].(map[string]any)
			runID, _ := result["run_id"].(string)
			if result["workflow_id"] != args["workflow_id"] || result["started"] != true || runID == "" {
				t.Fatalf("result = %#v, want a new run of %v", result, args["workflow_id"])
			}
			return runID
		}

		t.Run("input through a codec", func(t *testing.T) {
			runID := startRun(t, map[string]any{"target": "dev-passthrough", "workflow_id": "start-order", "workflow_type": "OrderWorkflow", "input": []any{map[string]any{"order_id": "s1"}}})
			var result map[string]string
			if err := c.GetWorkflow(ctx, "start-order", runID).Get(ctx, &result); err != nil {
				t.Fatal(err)
			}
			input := startedEvent(t, "start-order", runID).GetInput().GetPayloads()
			if len(input) != 1 || string(input[0].GetMetadata()["encoding"]) != "binary/zlib" || result["payment"] != "payment-authorized:s1" {
				t.Errorf("input = %v, result = %v; want one binary/zlib payload and the payment for order s1", input, result)
			}
		})

		t.Run("input without a codec", func(t *testing.T) {
			runID := startRun(t, map[string]any{"target": "dev-omit", "workflow_id": "start-unpolled", "workflow_type": "OrderWorkflow", "input": []any{map[string]any{"order_id": json.Number("9007199254740993")}, nil}})
			a := startedEvent(t, "start-unpolled", runID)
			want := &commonpb.Payloads{Payloads: []*commonpb.Payload{
				{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`{"order_id":9007199254740993}`)},
				{Metadata: map[string][]byte{"encoding": []byte("binary/null")}},
			}}
			if !proto.Equal(a.GetInput(), want) || a.GetIdentity() != "test" || a.GetTaskQueue().GetName() != "start-unpolled" {
				t.Errorf("started event = %v, want input %v, identity test and task queue start-unpolled", a, want)
			}
		})

		t.Run("workflow type the target does not declare", func(t *testing.T) {
			for _, tt := range []struct{ target, name, workflowType, workflowID string }{
				{"dev-passthrough", "dev-passthrough", "waitForSignal", "start-declared-elsewhere"},
				{"dev-omit", "dev-omit", "continueOnce", "start-declared-nowhere"},
				{"local", "dev", "OrderWorkflow", "start-on-target-without-workflows"},
			} {
				got := callToolError(t, "start_workflow", map[string]any{"target": tt.target, "workflow_id": tt.workflowID, "workflow_type": tt.workflowType})
				want := map[string]any{"code": "not_found", "message": fmt.Sprintf("workflow type %q is not one you can start on target %s, so no run was started; list_startable_workflows lists the ones you can", tt.workflowType, tt.name), "retryable": false}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("%s on %s: error = %#v, want %#v", tt.workflowType, tt.target, got, want)
				}
				if _, err := c.DescribeWorkflowExecution(ctx, tt.workflowID, ""); !errors.As(err, new(*serviceerror.NotFound)) {
					t.Errorf("describing %s: err = %v, want NotFound", tt.workflowID, err)
				}
			}
		})

		t.Run("input the codec server does not encode", func(t *testing.T) {
			got := callToolError(t, "start_workflow", map[string]any{"target": "dev-unauthorized", "workflow_id": "start-unencoded", "workflow_type": "OrderWorkflow", "input": []any{"s2"}})
			want := map[string]any{"code": "encode_failed", "message": "input was not encoded, so no run was started: the codec server responded HTTP 401 Unauthorized", "retryable": false}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("error = %#v, want %#v", got, want)
			}
			if _, err := c.DescribeWorkflowExecution(ctx, "start-unencoded", ""); !errors.As(err, new(*serviceerror.NotFound)) {
				t.Errorf("describing start-unencoded: err = %v, want NotFound", err)
			}
		})

		t.Run("workflow ID policies", func(t *testing.T) {
			const id, conflict, reuse = "start-policies", "workflow_id_conflict_policy", "workflow_id_reuse_policy"
			args := func(policy, value string) map[string]any {
				a := map[string]any{"target": "dev-omit", "workflow_id": id, "workflow_type": "waitForSignal"}
				if policy != "" {
					a[policy] = value
				}
				return a
			}
			alreadyStarted := func(t *testing.T, policy, value, runID string) {
				t.Helper()
				got := callToolError(t, "start_workflow", args(policy, value))
				if msg, _ := got["message"].(string); got["code"] != "already_started" || got["retryable"] != false || !strings.Contains(msg, runID) {
					t.Errorf("%s %s: error = %#v, want already_started naming run %s", policy, value, got, runID)
				}
			}
			release := func(t *testing.T, runID string) {
				t.Helper()
				if err := c.SignalWorkflow(ctx, id, runID, "release", nil); err != nil {
					t.Fatal(err)
				}
				if err := c.GetWorkflow(ctx, id, runID).Get(ctx, nil); err != nil {
					t.Fatal(err)
				}
			}

			// Under fail, use_existing and reject_duplicate, a workflow ID with no runs gets a new run.
			for _, p := range []struct{ policy, value string }{{conflict, "fail"}, {conflict, "use_existing"}, {reuse, "reject_duplicate"}} {
				a := args(p.policy, p.value)
				a["workflow_id"] = id + "-" + p.value
				startRun(t, a)
			}
			first := startRun(t, args("", ""))
			alreadyStarted(t, "", "", first)
			alreadyStarted(t, conflict, "fail", first)
			if got := callTool(t, "start_workflow", args(conflict, "use_existing"))["result"]; !reflect.DeepEqual(got, map[string]any{"workflow_id": id, "run_id": first, "started": false}) {
				t.Errorf("use_existing: result = %#v, want run %s with started false", got, first)
			}
			for policy, value := range map[string]string{conflict: "terminate_existing", reuse: "terminate_if_running"} {
				if got := callToolError(t, "start_workflow", args(policy, value)); got["code"] != "invalid_argument" {
					t.Errorf("%s %s: error = %#v, want invalid_argument", policy, value, got)
				}
			}
			// The run completes only if no call above terminated it.
			release(t, first)
			alreadyStarted(t, reuse, "reject_duplicate", first)
			alreadyStarted(t, reuse, "allow_duplicate_failed_only", first)
			second := startRun(t, args(reuse, "allow_duplicate"))
			if err := c.TerminateWorkflow(ctx, id, second, "stopped by test"); err != nil {
				t.Fatal(err)
			}
			third := startRun(t, args(reuse, "allow_duplicate_failed_only"))
			release(t, third)
			startRun(t, args("", ""))
		})
	})

	t.Run("workflows by profile", func(t *testing.T) {
		issuer, sign := newTestIssuer(t, nil)
		authCfg, err := config.Parse(fmt.Appendf(nil, "listen: 127.0.0.1:0\n"+
			"allow_writes: true\n"+
			"targets:\n"+
			"  - {name: orders, description: x, address: %[1]q, namespace: default, workflows: [{type: OrderWorkflow, task_queue: by-profile-orders-OrderWorkflow}, {type: waitForSignal, task_queue: by-profile-orders-waitForSignal}]}\n"+
			"  - {name: signals, description: x, address: %[1]q, namespace: default, workflows: [{type: OrderWorkflow, task_queue: by-profile-signals-OrderWorkflow}, {type: waitForSignal, task_queue: by-profile-signals-waitForSignal}]}\n"+
			"auth: {resource: https://mcp.example.com/mcp, issuer: %[2]q, audience: operator, required_scopes: [temporal.read]}\n"+
			"authorization:\n"+
			"  profiles:\n"+
			"    orders: {tools: [start_workflow], workflows: [OrderWorkflow], targets: [orders], allow_writes: true}\n"+
			"    signals: {tools: [start_workflow], workflows: [waitForSignal], targets: [orders, signals], allow_writes: true}\n"+
			"    disabled: {tools: [start_workflow], workflows: [waitForSignal], targets: [orders, signals]}\n"+
			"    readers: {targets: [orders, signals]}\n"+
			"  rules:\n"+
			"    - {claim_name: groups, claim_value: orders, profile: orders}\n"+
			"    - {claim_name: groups, claim_value: signals, profile: signals}\n"+
			"    - {claim_name: groups, claim_value: disabled, profile: disabled}\n"+
			"    - {claim_name: groups, claim_value: readers, profile: readers}\n", dev.FrontendHostPort(), issuer), "")
		if err != nil {
			t.Fatal(err)
		}
		authClients, err := mcptemporal.NewClients(authCfg, "http", "test", "0", slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		logger := slog.New(slog.NewTextHandler(t.Output(), nil))
		s, err := NewServer(t.Context(), t.Context(), "temporal", "0", authCfg, authClients, newRenderer(t, authCfg, logger), t.Output(), logger)
		if err != nil {
			t.Fatal(err)
		}
		mux := NewMux(s.Server, authCfg, logger)
		// Each declaration has its own task queue, so a run's task queue shows which declaration started it.
		taskQueue := func(target, workflowType string) string { return "by-profile-" + target + "-" + workflowType }
		workflow := func(target, workflowType string) any {
			return map[string]any{"type": workflowType, "task_queue": taskQueue(target, workflowType), "description": nil, "input_schema": nil}
		}
		readTools := []string{"check_connection", "count_workflows", "get_schedules", "get_task_queues", "get_workflow_history", "get_workflow_history_summary", "get_workflows", "list_available_targets", "list_search_attributes", "query_workflow", "search_schedules", "search_workflows"}
		tests := []struct {
			groups  []any
			tools   []string
			listed  map[string][]any
			started [][2]string
			refused [][2]string
		}{
			{
				groups:  []any{"orders"},
				tools:   []string{"list_startable_workflows", "start_workflow"},
				listed:  map[string][]any{"orders": {workflow("orders", "OrderWorkflow")}},
				started: [][2]string{{"orders", "OrderWorkflow"}},
				refused: [][2]string{{"orders", "waitForSignal"}, {"orders", "continueOnce"}},
			},
			{
				groups:  []any{"signals"},
				tools:   []string{"list_startable_workflows", "start_workflow"},
				listed:  map[string][]any{"orders": {workflow("orders", "waitForSignal")}, "signals": {workflow("signals", "waitForSignal")}},
				started: [][2]string{{"orders", "waitForSignal"}, {"signals", "waitForSignal"}},
				refused: [][2]string{{"orders", "OrderWorkflow"}, {"signals", "OrderWorkflow"}},
			},
			{
				groups:  []any{"orders", "signals"},
				tools:   []string{"list_startable_workflows", "start_workflow"},
				listed:  map[string][]any{"orders": {workflow("orders", "OrderWorkflow"), workflow("orders", "waitForSignal")}, "signals": {workflow("signals", "waitForSignal")}},
				started: [][2]string{{"orders", "OrderWorkflow"}},
				refused: [][2]string{{"signals", "OrderWorkflow"}},
			},
			{
				groups: []any{"disabled"},
			},
			{
				groups:  []any{"orders", "disabled"},
				tools:   []string{"list_startable_workflows", "start_workflow"},
				listed:  map[string][]any{"orders": {workflow("orders", "OrderWorkflow")}},
				refused: [][2]string{{"orders", "waitForSignal"}},
			},
			{
				groups: []any{"readers"},
				tools:  readTools,
			},
			{
				groups: []any{"readers", "orders"},
				tools:  slices.Sorted(slices.Values(append(slices.Clone(readTools), "list_startable_workflows", "start_workflow"))),
				listed: map[string][]any{"orders": {workflow("orders", "OrderWorkflow")}},
			},
		}
		for i, tt := range tests {
			t.Run(fmt.Sprint(tt.groups), func(t *testing.T) {
				session := connectTo(t, mux, bearer(sign(map[string]any{"groups": tt.groups})))
				list, err := session.ListTools(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				var tools []string
				for _, tool := range list.Tools {
					tools = append(tools, tool.Name)
				}
				if !slices.Equal(tools, tt.tools) {
					t.Errorf("tools/list = %v, want %v", tools, tt.tools)
				}
				if !slices.Contains(tools, "list_startable_workflows") {
					return
				}
				validate := outputValidator(t, session)
				call := func(t *testing.T, name string, args map[string]any) *mcp.CallToolResult {
					t.Helper()
					res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
					if err != nil {
						t.Fatal(err)
					}
					if !res.IsError {
						validate(t, name, res)
					}
					return res
				}
				for _, target := range []string{"orders", "signals"} {
					res := call(t, "list_startable_workflows", map[string]any{"target": target})
					want, ok := tt.listed[target]
					if !ok {
						if got := errorContent(t, res); got["code"] != "not_found" || got["message"] != fmt.Sprintf("unknown target %q", target) {
							t.Errorf("list_startable_workflows on %s: error = %#v, want unknown target", target, got)
						}
						continue
					}
					if got := res.StructuredContent; res.IsError || !reflect.DeepEqual(got, map[string]any{"target": target, "result": map[string]any{"workflows": want}, "complete": true, "next_call": nil}) {
						t.Errorf("list_startable_workflows on %s = %v, want workflows %#v", target, res.Content[0].(*mcp.TextContent).Text, want)
					}
				}
				workflowID := func(start [2]string) string { return fmt.Sprintf("by-profile-%d-%s-%s", i, start[0], start[1]) }
				for _, start := range tt.started {
					res := call(t, "start_workflow", map[string]any{"target": start[0], "workflow_id": workflowID(start), "workflow_type": start[1], "input": []any{map[string]any{"order_id": "p1"}}})
					if res.IsError || res.StructuredContent.(map[string]any)["result"].(map[string]any)["started"] != true {
						t.Errorf("starting %s on %s = %s, want a started run", start[1], start[0], res.Content[0].(*mcp.TextContent).Text)
					}
					desc, err := c.DescribeWorkflowExecution(ctx, workflowID(start), "")
					if info := desc.GetWorkflowExecutionInfo(); err != nil || info.GetType().GetName() != start[1] || info.GetTaskQueue() != taskQueue(start[0], start[1]) {
						t.Errorf("describing %s: info = %v, err = %v; want a run of %s on task queue %s", workflowID(start), info, err, start[1], taskQueue(start[0], start[1]))
					}
				}
				for _, start := range tt.refused {
					got := errorContent(t, call(t, "start_workflow", map[string]any{"target": start[0], "workflow_id": workflowID(start), "workflow_type": start[1]}))
					want := map[string]any{"code": "not_found", "message": fmt.Sprintf("workflow type %q is not one you can start on target %s, so no run was started; list_startable_workflows lists the ones you can", start[1], start[0]), "retryable": false}
					if !reflect.DeepEqual(got, want) {
						t.Errorf("starting %s on %s: error = %#v, want %#v", start[1], start[0], got, want)
					}
					if _, err := c.DescribeWorkflowExecution(ctx, workflowID(start), ""); !errors.As(err, new(*serviceerror.NotFound)) {
						t.Errorf("describing %s: err = %v, want NotFound", workflowID(start), err)
					}
				}
			})
		}
	})

	t.Run("schedules", func(t *testing.T) {
		scheduled := fixture.OrderInput{OrderID: "scheduled", CatalogShouldFail: true, RetryIntervalSeconds: 3600}
		orders, err := c.ScheduleClient().Create(ctx, client.ScheduleOptions{
			ID:   "orders-schedule",
			Spec: client.ScheduleSpec{CronExpressions: []string{"30 9 1 1 * 2099"}},
			Action: &client.ScheduleWorkflowAction{
				ID:                       "scheduled-order",
				Workflow:                 fixture.OrderWorkflow,
				Args:                     []any{scheduled},
				TaskQueue:                fixture.TaskQueue,
				WorkflowExecutionTimeout: 24 * time.Hour,
				RetryPolicy:              &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute, MaximumAttempts: 3, NonRetryableErrorTypes: []string{"OrderRejected"}},
				Memo:                     map[string]any{"note": "nightly"},
				TypedSearchAttributes:    temporal.NewSearchAttributes(temporal.NewSearchAttributeKeyKeyword("OrderId").ValueSet("scheduled")),
			},
			Overlap:       enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
			CatchupWindow: 10 * time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		paused, err := c.ScheduleClient().Create(ctx, client.ScheduleOptions{
			ID: "paused-schedule",
			Spec: client.ScheduleSpec{
				Intervals:    []client.ScheduleIntervalSpec{{Every: time.Hour, Offset: 15 * time.Minute}},
				StartAt:      time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC),
				EndAt:        time.Date(2099, 12, 31, 0, 0, 0, 0, time.UTC),
				TimeZoneName: "UTC",
			},
			Action:           &client.ScheduleWorkflowAction{ID: "paused-wait", Workflow: waitForSignal, TaskQueue: fixture.TaskQueue},
			Overlap:          enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
			PauseOnFailure:   true,
			Paused:           true,
			Note:             "paused for maintenance",
			RemainingActions: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := orders.Trigger(ctx, client.ScheduleTriggerOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := paused.Update(ctx, client.ScheduleUpdateOptions{DoUpdate: func(in client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			return &client.ScheduleUpdate{Schedule: &in.Description.Schedule}, nil
		}}); err != nil {
			t.Fatal(err)
		}
		var ordersDesc, pausedDesc *client.ScheduleDescription
		waitUntil(ctx, t, "the first triggered run to start and the clock to reach the next whole second, so the second run gets its own workflow ID", func() bool {
			if ordersDesc, err = orders.Describe(ctx); err != nil {
				t.Fatal(err)
			}
			return len(ordersDesc.Info.RecentActions) == 1 && !time.Now().Before(ordersDesc.Info.RecentActions[0].ActualTime.Truncate(time.Second).Add(time.Second))
		})
		if err := orders.Trigger(ctx, client.ScheduleTriggerOptions{Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL}); err != nil {
			t.Fatal(err)
		}
		waitUntil(ctx, t, "the second triggered run to start and the update to apply", func() bool {
			if ordersDesc, err = orders.Describe(ctx); err != nil {
				t.Fatal(err)
			}
			if pausedDesc, err = paused.Describe(ctx); err != nil {
				t.Fatal(err)
			}
			return len(ordersDesc.Info.RecentActions) == 2 && pausedDesc.Info.LastUpdateAt.After(pausedDesc.Info.CreatedAt)
		})
		first, second := ordersDesc.Info.RecentActions[0], ordersDesc.Info.RecentActions[1]
		// The scheduler does not track runs started under AllowAll, so it keeps showing them Running.
		if err := c.TerminateWorkflow(ctx, second.StartWorkflowResult.WorkflowID, "", "stopped by test"); err != nil {
			t.Fatal(err)
		}
		retried, err := c.ScheduleClient().Create(ctx, client.ScheduleOptions{
			ID:     "retried-schedule",
			Spec:   client.ScheduleSpec{CronExpressions: []string{"0 0 1 1 * 2020"}},
			Action: &client.ScheduleWorkflowAction{ID: "retried", Workflow: failFirstAttempt, TaskQueue: fixture.TaskQueue, RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 2}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := retried.Trigger(ctx, client.ScheduleTriggerOptions{Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL}); err != nil {
			t.Fatal(err)
		}
		visible := func(schedule string, counts map[string]int64) bool {
			for status, want := range counts {
				n, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Query: "TemporalScheduledById = '" + schedule + "' AND ExecutionStatus = '" + status + "'"})
				if err != nil {
					t.Fatal(err)
				}
				if n.GetCount() != want {
					return false
				}
			}
			return true
		}

		// Backfilling a range again reuses the workflow IDs of the first backfill's runs.
		backfilled, err := c.ScheduleClient().Create(ctx, client.ScheduleOptions{
			ID:     "backfilled-schedule",
			Spec:   client.ScheduleSpec{CronExpressions: []string{"0 0 1,2 1 * 2020"}},
			Action: &client.ScheduleWorkflowAction{ID: "backfilled", Workflow: continueOnce, Args: []any{false}, TaskQueue: fixture.TaskQueue},
		})
		if err != nil {
			t.Fatal(err)
		}
		backfill := func() {
			t.Helper()
			r := client.ScheduleBackfill{Start: time.Date(2019, 12, 31, 0, 0, 0, 0, time.UTC), End: time.Date(2020, 1, 3, 0, 0, 0, 0, time.UTC), Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL}
			if err := backfilled.Backfill(ctx, client.ScheduleBackfillOptions{Backfill: []client.ScheduleBackfill{r}}); err != nil {
				t.Fatal(err)
			}
		}
		backfill()
		waitUntil(ctx, t, "the first backfill's runs to continue as new and complete", func() bool {
			return visible("backfilled-schedule", map[string]int64{"ContinuedAsNew": 2, "Completed": 2})
		})
		if err := backfilled.Update(ctx, client.ScheduleUpdateOptions{DoUpdate: func(in client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			in.Description.Schedule.Action = &client.ScheduleWorkflowAction{ID: "backfilled", Workflow: waitForSignal, TaskQueue: fixture.TaskQueue}
			return &client.ScheduleUpdate{Schedule: &in.Description.Schedule}, nil
		}}); err != nil {
			t.Fatal(err)
		}
		backfill()
		var rerun []client.ScheduleActionResult
		waitUntil(ctx, t, "the second backfill's runs to start", func() bool {
			desc, err := backfilled.Describe(ctx)
			if err != nil {
				t.Fatal(err)
			}
			rerun = desc.Info.RecentActions
			return len(rerun) == 4
		})
		// The third run completes and is reset to before its signal, and the fourth is deleted.
		reset, deleted := rerun[2].StartWorkflowResult.WorkflowID, rerun[3].StartWorkflowResult.WorkflowID
		if _, err := c.WorkflowService().DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: deleted}}); err != nil {
			t.Fatal(err)
		}
		if err := c.SignalWorkflow(ctx, reset, "", "release", nil); err != nil {
			t.Fatal(err)
		}
		if err := c.GetWorkflow(ctx, reset, "").Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
			Namespace:                 "default",
			WorkflowExecution:         &commonpb.WorkflowExecution{WorkflowId: reset},
			WorkflowTaskFinishEventId: 4,
			RequestId:                 "backfilled-reset",
			ResetReapplyExcludeTypes:  []enumspb.ResetReapplyExcludeType{enumspb.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL},
		}); err != nil {
			t.Fatal(err)
		}
		if err := c.TerminateWorkflow(ctx, reset, "", "stopped by test"); err != nil {
			t.Fatal(err)
		}
		waitUntil(ctx, t, "Visibility to show how every run ended, and all four schedules and their seven starts", func() bool {
			if !visible("orders-schedule", map[string]int64{"Running": 1, "Terminated": 1}) || !visible("retried-schedule", map[string]int64{"Failed": 1, "Completed": 1}) ||
				!visible("backfilled-schedule", map[string]int64{"Running": 0, "Completed": 3, "Terminated": 1}) {
				return false
			}
			iter, err := c.ScheduleClient().List(ctx, client.ScheduleListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			n, starts := 0, 0
			for iter.HasNext() {
				s, err := iter.Next()
				if err != nil {
					t.Fatal(err)
				}
				n, starts = n+1, starts+len(s.RecentActions)
			}
			return n == 4 && starts == 7
		})
		retriedRun, err := retried.Describe(ctx)
		if err != nil {
			t.Fatal(err)
		}

		at := func(t time.Time) any { return t.Format(time.RFC3339Nano) }
		runOf := func(a client.ScheduleActionResult) map[string]any {
			return map[string]any{"workflow_id": a.StartWorkflowResult.WorkflowID, "run_id": a.StartWorkflowResult.FirstExecutionRunID}
		}
		recentOf := func(a client.ScheduleActionResult, status string) any {
			return map[string]any{"schedule_time": at(a.ScheduleTime), "actual_time": at(a.ActualTime), "start_workflow_result": runOf(a), "status": status}
		}
		ordersEntry := map[string]any{
			"schedule_id": "orders-schedule", "workflow_type": "OrderWorkflow", "paused": false, "notes": "", "next_action_time": "2099-01-01T09:30:00Z",
			"latest_action": recentOf(second, "Terminated"), "recent_action_counts": map[string]any{"Running": 1.0, "Terminated": 1.0}, "oldest_action_time": at(first.ActualTime),
		}
		pausedEntry := map[string]any{
			"schedule_id": "paused-schedule", "workflow_type": "waitForSignal", "paused": true, "notes": "paused for maintenance", "next_action_time": "2099-01-01T00:15:00Z",
			"latest_action": nil, "recent_action_counts": map[string]any{}, "oldest_action_time": nil,
		}
		backfilledRecent := []any{recentOf(rerun[0], "Completed"), recentOf(rerun[1], "Unknown"), recentOf(rerun[2], "Terminated"), recentOf(rerun[3], "Unknown")}
		backfilledEntry := map[string]any{
			"schedule_id": "backfilled-schedule", "workflow_type": "waitForSignal", "paused": false, "notes": "", "next_action_time": nil,
			"latest_action": backfilledRecent[3], "recent_action_counts": map[string]any{"Completed": 1.0, "Terminated": 1.0, "Unknown": 2.0}, "oldest_action_time": at(rerun[0].ActualTime),
		}
		retriedAction := retriedRun.Info.RecentActions[0]
		retriedEntry := map[string]any{
			"schedule_id": "retried-schedule", "workflow_type": "failFirstAttempt", "paused": false, "notes": "", "next_action_time": nil,
			"latest_action": recentOf(retriedAction, "Completed"), "recent_action_counts": map[string]any{"Completed": 1.0}, "oldest_action_time": at(retriedAction.ActualTime),
		}
		listed := map[any]any{}
		name, args := "search_schedules", map[string]any{"target": "local", "page_size": 1}
		for calls := 1; ; calls++ {
			env := callTool(t, name, args)
			for _, s := range env["result"].(map[string]any)["schedules"].([]any) {
				listed[s.(map[string]any)["schedule_id"]] = s
			}
			if env["complete"] == true {
				break
			}
			if calls == 5 {
				t.Fatalf("still not complete after %d pages of 1", calls)
			}
			next := env["next_call"].(map[string]any)
			name, args = next["name"].(string), next["arguments"].(map[string]any)
			if args["target"] != "dev" {
				t.Errorf("next_call target = %v, want the target's name, dev", args["target"])
			}
		}
		if want := map[any]any{"orders-schedule": ordersEntry, "paused-schedule": pausedEntry, "backfilled-schedule": backfilledEntry, "retried-schedule": retriedEntry}; !reflect.DeepEqual(listed, want) {
			t.Errorf("listed schedules = %#v, want %#v", listed, want)
		}
		if got := callTool(t, "search_schedules", map[string]any{"target": "dev", "query": "TemporalSchedulePaused = true"})["result"]; !reflect.DeepEqual(got, map[string]any{"schedules": []any{pausedEntry}}) {
			t.Errorf("paused schedules = %#v, want only paused-schedule", got)
		}

		span := func(start, end float64) any { return map[string]any{"start": start, "end": end, "step": 1.0} }
		wantOrders := map[string]any{
			"spec": map[string]any{
				"structured_calendar": []any{map[string]any{
					"second": []any{span(0, 0)}, "minute": []any{span(30, 30)}, "hour": []any{span(9, 9)}, "day_of_month": []any{span(1, 1)},
					"month": []any{span(1, 1)}, "year": []any{span(2099, 2099)}, "day_of_week": []any{span(0, 6)}, "comment": "",
				}},
				"interval": []any{}, "exclude_structured_calendar": []any{}, "start_time": nil, "end_time": nil, "jitter": "0s", "timezone_name": "",
			},
			"action": map[string]any{
				"workflow_id":                "scheduled-order",
				"workflow_type":              "OrderWorkflow",
				"task_queue":                 fixture.TaskQueue,
				"input":                      []any{decoded(map[string]any{"order_id": "scheduled", "catalog_should_fail": true, "retry_interval_seconds": 3600.0})},
				"workflow_execution_timeout": "86400s",
				"workflow_run_timeout":       "0s",
				"workflow_task_timeout":      "0s",
				"retry_policy":               map[string]any{"initial_interval": "1s", "backoff_coefficient": 2.0, "maximum_interval": "60s", "maximum_attempts": 3.0, "non_retryable_error_types": []any{"OrderRejected"}},
				"memo":                       map[string]any{"note": decoded("nightly")},
				"search_attributes":          map[string]any{"OrderId": "scheduled"},
			},
			"policies": map[string]any{"overlap_policy": "Skip", "catchup_window": "600s", "pause_on_failure": false, "keep_original_workflow_id": false},
			"state":    map[string]any{"paused": false, "notes": "", "limited_actions": false, "remaining_actions": 0.0},
			"info": map[string]any{
				"action_count": 2.0, "missed_catchup_window": 0.0, "overlap_skipped": 0.0, "buffer_dropped": 0.0, "buffer_size": 0.0,
				"recent_actions":      []any{recentOf(first, "Running"), recentOf(second, "Terminated")},
				"future_action_times": []any{"2099-01-01T09:30:00Z"},
				"create_time":         at(ordersDesc.Info.CreatedAt),
				"update_time":         nil,
			},
		}
		wantPaused := map[string]any{
			"spec": map[string]any{
				"structured_calendar": []any{}, "interval": []any{map[string]any{"interval": "3600s", "phase": "900s"}}, "exclude_structured_calendar": []any{},
				"start_time": "2099-01-01T00:00:00Z", "end_time": "2099-12-31T00:00:00Z", "jitter": "0s", "timezone_name": "UTC",
			},
			"action": map[string]any{
				"workflow_id": "paused-wait", "workflow_type": "waitForSignal", "task_queue": fixture.TaskQueue, "input": []any{},
				"workflow_execution_timeout": "0s", "workflow_run_timeout": "0s", "workflow_task_timeout": "0s", "retry_policy": nil, "memo": map[string]any{}, "search_attributes": map[string]any{},
			},
			"policies": map[string]any{"overlap_policy": "AllowAll", "catchup_window": "31536000s", "pause_on_failure": true, "keep_original_workflow_id": false},
			"state":    map[string]any{"paused": true, "notes": "paused for maintenance", "limited_actions": true, "remaining_actions": 3.0},
			"info": map[string]any{
				"action_count": 0.0, "missed_catchup_window": 0.0, "overlap_skipped": 0.0, "buffer_dropped": 0.0, "buffer_size": 0.0, "recent_actions": []any{},
				"future_action_times": []any{"2099-01-01T00:15:00Z", "2099-01-01T01:15:00Z", "2099-01-01T02:15:00Z"},
				"create_time":         at(pausedDesc.Info.CreatedAt),
				"update_time":         at(pausedDesc.Info.LastUpdateAt),
			},
		}
		env := callTool(t, "get_schedules", map[string]any{"target": "local", "schedule_ids": []any{"orders-schedule", "paused-schedule", "no-such-schedule", "backfilled-schedule"}})
		if env["target"] != "dev" || env["complete"] != true || env["next_call"] != nil {
			t.Errorf("envelope = %#v, want target dev, complete true and next_call null", env)
		}
		entries := env["result"].([]any)
		if len(entries) != 4 {
			t.Fatalf("get_schedules = %#v, want 4 entries", entries)
		}
		if want := []any{
			map[string]any{"schedule_id": "orders-schedule", "schedule": wantOrders, "error": nil},
			map[string]any{"schedule_id": "paused-schedule", "schedule": wantPaused, "error": nil},
		}; !reflect.DeepEqual(entries[:2], want) {
			t.Errorf("get_schedules = %#v\nwant %#v", entries[:2], want)
		}
		missing := entries[2].(map[string]any)
		if e, _ := missing["error"].(map[string]any); missing["schedule_id"] != "no-such-schedule" || missing["schedule"] != nil || e["code"] != "not_found" {
			t.Errorf("entry for no-such-schedule = %#v, want error not_found and no schedule", missing)
		}
		if got := entries[3].(map[string]any)["schedule"].(map[string]any)["info"].(map[string]any)["recent_actions"]; !reflect.DeepEqual(got, backfilledRecent) {
			t.Errorf("backfilled-schedule's recent_actions = %#v\nwant %#v", got, backfilledRecent)
		}

		for _, tt := range []struct {
			target      string
			input, memo any
		}{
			{"dev-passthrough", stored(t, scheduled), stored(t, "nightly")},
			{"dev-omit", omitted(t, "payload_handling", "", scheduled), omitted(t, "payload_handling", "", "nightly")},
			{"dev-unredacted", omitted(t, "redaction_failed", unredacted, scheduled), omitted(t, "redaction_failed", unredacted, "nightly")},
		} {
			a := callTool(t, "get_schedules", map[string]any{"target": tt.target, "schedule_ids": []any{"orders-schedule"}})["result"].([]any)[0].(map[string]any)["schedule"].(map[string]any)["action"].(map[string]any)
			if !reflect.DeepEqual(a["input"], []any{tt.input}) || !reflect.DeepEqual(a["memo"], map[string]any{"note": tt.memo}) {
				t.Errorf("%s: input = %#v, memo = %#v; want %#v and note %#v", tt.target, a["input"], a["memo"], tt.input, tt.memo)
			}
		}
	})
}
