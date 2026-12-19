package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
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

func TestGetWorkflowsOnDevServer(t *testing.T) {
	d := useDevServer(t)
	ctx, c := d.ctx, d.c
	callGetWorkflows := func(t *testing.T, args any) *mcp.CallToolResult {
		t.Helper()
		res, err := d.session.CallTool(ctx, &mcp.CallToolParams{Name: "get_workflows", Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		text := res.Content[0].(*mcp.TextContent).Text
		for _, addr := range d.addresses {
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
		d.validateOutput(t, "get_workflows", res)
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
		for iter := c.GetWorkflowHistory(ctx, "order-88231", d.failed.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT); iter.HasNext(); {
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
			map[string]any{"workflow_id": "order-88231", "run_id": d.failed.GetRunID()},
			// A null run_id is an omitted run_id.
			map[string]any{"workflow_id": "order-88231", "run_id": nil},
		) {
			check(t, run, map[string]any{
				"workflow_id":           "order-88231",
				"run_id":                d.failed.GetRunID(),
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
			map[string]any{"workflow_id": "order-88231", "run_id": d.latestRunID},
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
		d.validateOutput(t, "get_workflows", res)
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
			"run_id":  d.completed.GetRunID(),
			"status":  "Completed",
			"result":  []any{decoded(map[string]any{"enrichment": "product-enriched:1", "payment": "payment-authorized:1"})},
			"failure": nil,
			"memo":    map[string]any{"note": decoded("gift")},
		})
	})

	t.Run("payload handling", func(t *testing.T) {
		stored := func(value any) map[string]any {
			return map[string]any{"handling": "passthrough", "encoding": "binary/zlib", "data": base64.StdEncoding.EncodeToString(d.encode(t, value).GetData())}
		}
		omitted := func(reason, why string, value any) map[string]any {
			f := map[string]any{"handling": "omitted", "reason": reason, "encoding": "binary/zlib", "size_bytes": float64(len(d.encode(t, value).GetData()))}
			if why != "" {
				f["error"] = why
			}
			return f
		}
		const unauthorized, unredacted = "the codec server responded HTTP 401 Unauthorized", "could not connect to the redaction server: connection refused"
		result := map[string]string{"enrichment": "product-enriched:1", "payment": "payment-authorized:1"}
		for _, tt := range []struct {
			target       string
			result, memo map[string]any
		}{
			{"dev-passthrough", stored(result), stored("gift")},
			{"dev-omit", omitted("payload_handling", "", result), omitted("payload_handling", "", "gift")},
			{"dev-unauthorized", omitted("decode_failed", unauthorized, result), omitted("decode_failed", unauthorized, "gift")},
			{"dev-unredacted", omitted("redaction_failed", unredacted, result), omitted("redaction_failed", unredacted, "gift")},
		} {
			t.Run(tt.target, func(t *testing.T) {
				check(t, getRuns(t, tt.target, map[string]any{"workflow_id": "order-completed"})[0], map[string]any{
					"run_id":  d.completed.GetRunID(),
					"status":  "Completed",
					"result":  []any{tt.result},
					"failure": nil,
					"memo":    map[string]any{"note": tt.memo},
				})
			})
		}
	})

	t.Run("continued as new", func(t *testing.T) {
		runs := getRuns(t, "dev", map[string]any{"workflow_id": "continue-once", "run_id": d.firstRunID}, map[string]any{"workflow_id": "continue-once"})
		check(t, runs[0], map[string]any{
			"run_id":               d.firstRunID,
			"status":               "ContinuedAsNew",
			"result":               nil,
			"new_execution_run_id": d.latestRunID,
		})
		check(t, runs[1], map[string]any{
			"run_id":               d.latestRunID,
			"status":               "Completed",
			"result":               []any{decoded(true)},
			"new_execution_run_id": nil,
		})
	})

	t.Run("running", func(t *testing.T) {
		run := getRuns(t, "dev", map[string]any{"workflow_id": "order-running"})[0]
		check(t, run, map[string]any{
			"run_id":     d.running.GetRunID(),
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
			"run_id": d.parent.GetRunID(),
			"status": "Running",
			"parent": nil,
			"pending_children": []any{map[string]any{
				"workflow_id":         "order-child",
				"run_id":              d.child.GetRunId(),
				"type":                "waitForSignal",
				"initiated_id":        float64(d.child.GetInitiatedId()),
				"parent_close_policy": "Terminate",
			}},
		})
		check(t, runs[1], map[string]any{
			"run_id":           d.child.GetRunId(),
			"type":             "waitForSignal",
			"parent":           map[string]any{"workflow_id": "order-parent", "run_id": d.parent.GetRunID()},
			"pending_children": empty,
		})
	})

	t.Run("heartbeating activity", func(t *testing.T) {
		run := getRuns(t, "dev", map[string]any{"workflow_id": "order-heartbeating"})[0]
		check(t, run, map[string]any{"run_id": d.heartbeating.GetRunID(), "status": "Running"})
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
			"run_id":         d.unpolled.GetRunID(),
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
		check(t, run, map[string]any{"run_id": d.delayed.GetRunID(), "status": "Running"})
		startTime, startErr := time.Parse(time.RFC3339Nano, fmt.Sprint(run["start_time"]))
		executionTime, executionErr := time.Parse(time.RFC3339Nano, fmt.Sprint(run["execution_time"]))
		if startErr != nil || executionErr != nil || executionTime.Sub(startTime) != time.Hour {
			t.Errorf("start_time = %v, execution_time = %v, want execution_time one hour after start_time", run["start_time"], run["execution_time"])
		}
	})

	t.Run("application failure details", func(t *testing.T) {
		check(t, getRuns(t, "dev", map[string]any{"workflow_id": "order-rejected"})[0], map[string]any{
			"run_id": d.rejected.GetRunID(),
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
			d.records.Reset()
			got := errorContent(t, callGetWorkflows(t, tt.args))
			if msg, _ := got["message"].(string); got["code"] != tt.code || got["retryable"] != tt.retryable || !strings.HasPrefix(msg, tt.messagePrefix) || len(got) != 3 {
				t.Errorf("error = %#v, want code %s, retryable %v and a message starting %q", got, tt.code, tt.retryable, tt.messagePrefix)
			}
			if calls := d.temporalCalls(t); calls != tt.calls {
				t.Errorf("temporal_calls = %v, want %v", calls, tt.calls)
			}
		})
	}
}
