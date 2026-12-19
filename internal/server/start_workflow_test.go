package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"google.golang.org/protobuf/proto"

	"github.com/temporalio/temporal-mcp/internal/config"
	mcptemporal "github.com/temporalio/temporal-mcp/internal/temporal"
)

func TestStartWorkflowOnDevServer(t *testing.T) {
	d := useDevServer(t)
	ctx, c := d.ctx, d.c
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
		result := d.callTool(t, "start_workflow", args)["result"].(map[string]any)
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
		workflowID := unique("start-unpolled")
		runID := startRun(t, map[string]any{"target": "dev-omit", "workflow_id": workflowID, "workflow_type": "OrderWorkflow", "input": []any{map[string]any{"order_id": json.Number("9007199254740993")}, nil}})
		a := startedEvent(t, workflowID, runID)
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
			got := d.callToolError(t, "start_workflow", map[string]any{"target": tt.target, "workflow_id": tt.workflowID, "workflow_type": tt.workflowType})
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
		got := d.callToolError(t, "start_workflow", map[string]any{"target": "dev-unauthorized", "workflow_id": "start-unencoded", "workflow_type": "OrderWorkflow", "input": []any{"s2"}})
		want := map[string]any{"code": "encode_failed", "message": "input was not encoded, so no run was started: the codec server responded HTTP 401 Unauthorized", "retryable": false}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("error = %#v, want %#v", got, want)
		}
		if _, err := c.DescribeWorkflowExecution(ctx, "start-unencoded", ""); !errors.As(err, new(*serviceerror.NotFound)) {
			t.Errorf("describing start-unencoded: err = %v, want NotFound", err)
		}
	})

	t.Run("workflow ID policies", func(t *testing.T) {
		const conflict, reuse = "workflow_id_conflict_policy", "workflow_id_reuse_policy"
		id := unique("start-policies")
		args := func(policy, value string) map[string]any {
			a := map[string]any{"target": "dev-omit", "workflow_id": id, "workflow_type": "waitForSignal"}
			if policy != "" {
				a[policy] = value
			}
			return a
		}
		alreadyStarted := func(t *testing.T, policy, value, runID string) {
			t.Helper()
			got := d.callToolError(t, "start_workflow", args(policy, value))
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
		if got := d.callTool(t, "start_workflow", args(conflict, "use_existing"))["result"]; !reflect.DeepEqual(got, map[string]any{"workflow_id": id, "run_id": first, "started": false}) {
			t.Errorf("use_existing: result = %#v, want run %s with started false", got, first)
		}
		for policy, value := range map[string]string{conflict: "terminate_existing", reuse: "terminate_if_running"} {
			if got := d.callToolError(t, "start_workflow", args(policy, value)); got["code"] != "invalid_argument" {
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
}

func TestWorkflowsByProfile(t *testing.T) {
	ctx, d := sharedDevServer(t)
	c := d.c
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
		"    - {claim_name: groups, claim_value: readers, profile: readers}\n", d.dev.FrontendHostPort(), issuer), "")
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
	readTools := []string{"check_connection", "count_workflows", "get_task_queues", "get_workflow_history", "get_workflow_history_summary", "get_workflows", "list_available_targets", "list_search_attributes", "query_workflow", "search_workflows"}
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
	prefix := unique("by-profile")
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
			workflowID := func(start [2]string) string { return fmt.Sprintf("%s-%d-%s-%s", prefix, i, start[0], start[1]) }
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
}
