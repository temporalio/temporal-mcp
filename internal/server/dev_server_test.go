package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/temporalio/temporal-mcp/internal/fixture"
)

// handlerNamespace is the namespace of the workflow that greetOperation starts, apart from the caller's.
const handlerNamespace = "nexus-handler"

var pages = []string{"page-1", "page-2", "page-3", "page-4", "page-5"}

const pagesQuery = "OrderId IN ('page-1', 'page-2', 'page-3', 'page-4', 'page-5') AND ExecutionStatus = 'Completed'"

func continueOnce(ctx workflow.Context, continued bool) (bool, error) {
	if !continued {
		return false, workflow.NewContinueAsNewError(ctx, continueOnce, true)
	}
	return true, nil
}

func waitForSignal(ctx workflow.Context) error {
	if err := workflow.SetQueryHandler(ctx, "greeting", func(greeting, name string) (string, error) { return greeting + ", " + name, nil }); err != nil {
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

// devServer is the shared dev server and the runs seeded in its default namespace. c and the config at configPath
// use namespace, which useNamespace replaces with one of the test's own.
type devServer struct {
	dev            *testsuite.DevServer
	c              client.Client
	encoded        *client.Options
	namespace      string
	config         func(namespace string) string
	configPath     string
	addresses      []string
	validateOutput func(*testing.T, string, *mcp.CallToolResult)

	failed, completed, running, parent, heartbeating, unpolled, delayed, rejected client.WorkflowRun
	child                                                                         *workflowpb.PendingChildExecutionInfo
	firstRunID, latestRunID                                                       string
}

var sharedDev struct {
	once   sync.Once
	server *devServer
	stop   []func()
}

func TestMain(m *testing.M) {
	m.Run()
	for _, stop := range slices.Backward(sharedDev.stop) {
		stop()
	}
}

// devTest is a test's MCP session on the shared dev server's tools, with the deadline of the test's calls and the
// audit records of its session.
type devTest struct {
	*devServer
	ctx     context.Context
	session *mcp.ClientSession
	records *bytes.Buffer
}

// useDevServer connects t to the shared dev server's tools on the namespace it was seeded in.
func useDevServer(t *testing.T) *devTest {
	t.Helper()
	ctx, d := sharedDevServer(t)
	return connectDevTest(ctx, t, d)
}

// useNamespace is useDevServer on a namespace of t's own, with searchAttributes, for a test that changes namespace
// state or must see only its own runs.
func useNamespace(t *testing.T, searchAttributes map[string]enumspb.IndexedValueType) *devTest {
	t.Helper()
	ctx, shared := sharedDevServer(t)
	d := *shared
	d.namespace = unique(t.Name())
	if _, err := d.c.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: d.namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if len(searchAttributes) > 0 {
		if _, err := d.c.OperatorService().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{Namespace: d.namespace, SearchAttributes: searchAttributes}); err != nil {
			t.Fatal(err)
		}
	}
	options := *d.encoded
	options.Namespace = d.namespace
	c, err := client.NewClientFromExisting(shared.c, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	d.c = c
	d.configPath = filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(d.configPath, []byte(d.config(d.namespace)), 0o600); err != nil {
		t.Fatal(err)
	}
	return connectDevTest(ctx, t, &d)
}

// sharedDevServer starts the dev server if no test has yet, and returns it with the deadline of t's calls.
func sharedDevServer(t *testing.T) (context.Context, *devServer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	sharedDev.once.Do(func() { sharedDev.server = startDevServer(ctx, t) })
	if sharedDev.server == nil {
		t.Fatal("the dev server failed to start in an earlier test")
	}
	return ctx, sharedDev.server
}

func connectDevTest(ctx context.Context, t *testing.T, d *devServer) *devTest {
	t.Helper()
	records := new(bytes.Buffer)
	session := connect(t, d.configPath, io.MultiWriter(t.Output(), records))
	return &devTest{devServer: d, ctx: ctx, session: session, records: records}
}

var uniqueNames atomic.Int64

// unique returns name with a suffix that no other call returns, so that what a test names on the shared dev server
// is new each time the test runs.
func unique(name string) string {
	return fmt.Sprintf("%s-%d", name, uniqueNames.Add(1))
}

// startDevServer starts the dev server and seeds it, leaving TestMain to stop it.
func startDevServer(ctx context.Context, t *testing.T) *devServer {
	cleanup := func(stop func()) { sharedDev.stop = append(sharedDev.stop, stop) }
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
	cleanup(codecServer.Close)
	dir, err := os.MkdirTemp("", "dev-server")
	if err != nil {
		t.Fatal(err)
	}
	cleanup(func() { os.RemoveAll(dir) })
	codecAuthorization := filepath.Join(dir, "codec-authorization")
	if err := os.WriteFile(codecAuthorization, []byte("Bearer codec-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	encoded := &client.Options{Identity: "test-client", DataConverter: converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), zlib)}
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
	cleanup(func() { _ = dev.Stop() })
	c := dev.Client()
	d := &devServer{dev: dev, c: c, encoded: encoded}

	w := fixture.NewWorker(c)
	w.RegisterWorkflow(continueOnce)
	w.RegisterWorkflow(waitForSignal)
	w.RegisterWorkflow(parentOfWaiting)
	w.RegisterWorkflow(runHeartbeating)
	w.RegisterWorkflow(rejectWithDetails)
	w.RegisterActivity(heartbeatThenWait)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	cleanup(w.Stop)
	for _, spec := range []*nexuspb.EndpointSpec{
		{Name: "greeter", Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: handlerNamespace, TaskQueue: "greeter"}}}},
		{Name: "summarized", Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: "default", TaskQueue: "summarized"}}}},
	} {
		if _, err := c.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{Spec: spec}); err != nil {
			t.Fatal(err)
		}
	}

	d.failed, err = fixture.StartFailedOrder(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.failed.Get(ctx, nil); err == nil {
		t.Fatal("order-88231 completed, want it to fail")
	}

	d.completed = d.start(ctx, t, "order-completed", map[string]any{"note": "gift"}, fixture.OrderWorkflow, fixture.OrderInput{OrderID: "1"})
	if err := d.completed.Get(ctx, nil); err != nil {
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
	d.firstRunID = d.start(ctx, t, "continue-once", nil, continueOnce, false).GetRunID()
	if err := c.GetWorkflow(ctx, "continue-once", "").Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	latest, err := c.DescribeWorkflowExecution(ctx, "continue-once", "")
	if err != nil {
		t.Fatal(err)
	}
	d.latestRunID = latest.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	stuck := fixture.OrderInput{OrderID: "2", CatalogShouldFail: true, RetryIntervalSeconds: 3600}
	d.running = d.start(ctx, t, "order-running", nil, fixture.OrderWorkflow, stuck)
	terminated := d.start(ctx, t, "order-terminated", nil, fixture.OrderWorkflow, stuck)
	if err := c.TerminateWorkflow(ctx, "order-terminated", "", "stopped by test"); err != nil {
		t.Fatal(err)
	}
	canceled := d.start(ctx, t, "order-canceled", nil, fixture.OrderWorkflow, stuck)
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
	d.parent = d.start(ctx, t, "order-parent", nil, parentOfWaiting)
	d.child = waitForDescribe(ctx, t, c, "order-parent", "the child workflow to start", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
		pc := desc.GetPendingChildren()
		return len(pc) == 1 && pc[0].GetRunId() != ""
	}).GetPendingChildren()[0]
	d.heartbeating = d.start(ctx, t, "order-heartbeating", nil, runHeartbeating)
	waitForDescribe(ctx, t, c, "order-heartbeating", "the activity heartbeat to be recorded", func(desc *workflowservice.DescribeWorkflowExecutionResponse) bool {
		pa := desc.GetPendingActivities()
		return len(pa) == 1 && len(pa[0].GetHeartbeatDetails().GetPayloads()) > 0
	})
	d.unpolled, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-unpolled", TaskQueue: "unpolled"}, fixture.OrderWorkflow, fixture.OrderInput{OrderID: "4"})
	if err != nil {
		t.Fatal(err)
	}
	d.delayed, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-delayed", TaskQueue: fixture.TaskQueue, StartDelay: time.Hour}, fixture.OrderWorkflow, fixture.OrderInput{OrderID: "5"})
	if err != nil {
		t.Fatal(err)
	}
	d.rejected = d.start(ctx, t, "order-rejected", nil, rejectWithDetails)
	if err := d.rejected.Get(ctx, nil); err == nil {
		t.Fatal("order-rejected completed, want it to fail")
	}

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
	v2.Stop()

	ledger := []worker.Worker{fixture.NewIncidentWorker(c), fixture.NewRecoveryWorker(c)}
	for _, w := range ledger {
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
	}
	recovered, err := fixture.StartLedgerEntry(ctx, c, "ledger-payments-recovered", fixture.LedgerEntry{Domain: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	if err := recovered.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	for _, w := range ledger {
		w.Stop()
	}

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

	d.config = func(namespace string) string {
		return fmt.Sprintf("listen: 127.0.0.1:0\nallow_writes: true\n"+
			"codecs:\n"+
			"  test: {endpoint: %[1]q, authorization_header: {file: %[2]q}}\n"+
			"  unauthorized: {endpoint: %[1]q}\n"+
			"targets:\n"+
			"  - {name: dev, aliases: [local], description: x, address: %[3]q, namespace: %[7]s, payload_handling: decode, codec: test}\n"+
			"  - {name: dev-passthrough, description: x, address: %[3]q, namespace: %[7]s, payload_handling: passthrough, codec: test, workflows: [{type: OrderWorkflow, task_queue: %[6]s}]}\n"+
			"  - name: dev-omit\n"+
			"    description: x\n"+
			"    address: %[3]q\n"+
			"    namespace: %[7]s\n"+
			"    workflows:\n"+
			"      - {type: OrderWorkflow, task_queue: start-unpolled, description: Authorizes payment for an order., input_schema: [{type: object, required: [order_id], properties: {order_id: {type: string}}}, {}]}\n"+
			"      - {type: waitForSignal, task_queue: %[6]s}\n"+
			"  - {name: dev-unauthorized, description: x, address: %[3]q, namespace: %[7]s, payload_handling: decode, codec: unauthorized, workflows: [{type: OrderWorkflow, task_queue: %[6]s}]}\n"+
			"  - {name: dev-unredacted, description: x, address: %[3]q, namespace: %[7]s, payload_handling: passthrough, payload_redaction_server: http://%[4]s/redact}\n"+
			"  - {name: dev-redacted, description: x, address: %[3]q, namespace: %[7]s, payload_handling: decode, codec: test, payload_redaction_server: \"%[1]s/redact\"}\n"+
			"  - {name: down, description: x, address: %[4]q, namespace: default}\n"+
			"  - {name: misconfigured, description: x, address: %[3]q, namespace: nosuchns}\n"+
			"  - {name: dev-handler, description: x, address: %[3]q, namespace: %[5]s}\n", codecServer.URL, codecAuthorization, dev.FrontendHostPort(), unreachable, handlerNamespace, fixture.TaskQueue, namespace)
	}
	d.namespace, d.configPath = "default", filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(d.configPath, []byte(d.config(d.namespace)), 0o600); err != nil {
		t.Fatal(err)
	}
	d.addresses = []string{dev.FrontendHostPort(), unreachable, strings.TrimPrefix(codecServer.URL, "http://")}
	d.validateOutput = outputValidator(t, connect(t, d.configPath, io.Discard))
	return d
}

func (d *devServer) start(ctx context.Context, t *testing.T, id string, memo map[string]any, wf any, args ...any) client.WorkflowRun {
	t.Helper()
	run, err := d.c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: fixture.TaskQueue, Memo: memo}, wf, args...)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

// encode returns value as the test's clients and workers store it.
func (d *devServer) encode(t *testing.T, value any) *commonpb.Payload {
	t.Helper()
	p, err := d.encoded.DataConverter.ToPayload(value)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func (d *devTest) temporalCalls(t *testing.T) float64 {
	t.Helper()
	var rec map[string]any
	if err := json.Unmarshal(d.records.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	return rec["temporal_calls"].(float64)
}

func (d *devTest) callTool(t *testing.T, name string, args map[string]any) map[string]any {
	t.Helper()
	res, err := d.session.CallTool(d.ctx, &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError {
		t.Fatalf("%s returned an error: %s", name, res.Content[0].(*mcp.TextContent).Text)
	}
	d.validateOutput(t, name, res)
	return res.StructuredContent.(map[string]any)
}

func (d *devTest) callToolError(t *testing.T, name string, args map[string]any) map[string]any {
	t.Helper()
	res, err := d.session.CallTool(d.ctx, &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	return errorContent(t, res)
}

func (d *devTest) callCounted(t *testing.T, name string, args map[string]any) (map[string]any, float64) {
	t.Helper()
	d.records.Reset()
	env := d.callTool(t, name, args)
	return env, d.temporalCalls(t)
}

func historyEvents(env map[string]any) []map[string]any {
	events := []map[string]any{}
	for _, e := range env["result"].(map[string]any)["events"].([]any) {
		events = append(events, e.(map[string]any))
	}
	return events
}

func typesOf(events []map[string]any) []string {
	types := []string{}
	for _, e := range events {
		types = append(types, e["event_type"].(string))
	}
	return types
}

func attributes(e map[string]any) map[string]any { return e["attributes"].(map[string]any) }

func (d *devTest) pageThrough(t *testing.T, name string, args map[string]any) ([]map[string]any, []float64) {
	t.Helper()
	var events []map[string]any
	var calls []float64
	for {
		env, n := d.callCounted(t, name, args)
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
