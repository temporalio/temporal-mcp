package server

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/api/workflowservice/v1"
)

func TestQueryWorkflowOnDevServer(t *testing.T) {
	d := useDevServer(t)
	ctx, c := d.ctx, d.c
	greet := map[string]any{"target": "dev", "workflow_id": "order-child", "run_id": d.child.GetRunId(), "query_type": "greeting", "input": []any{"hello", "Ada"}}
	if got, want := d.callTool(t, "query_workflow", greet), map[string]any{"target": "dev", "result": []any{decoded("hello, Ada")}, "complete": true, "next_call": nil}; !reflect.DeepEqual(got, want) {
		t.Errorf("greeting on dev = %#v, want %#v", got, want)
	}
	greet["target"] = "dev-omit"
	omitted := map[string]any{"handling": "omitted", "reason": "payload_handling", "encoding": "binary/zlib", "size_bytes": float64(len(d.encode(t, "hello, Ada").GetData()))}
	if got := d.callTool(t, "query_workflow", greet)["result"]; !reflect.DeepEqual(got, []any{omitted}) {
		t.Errorf("greeting on dev-omit: result = %#v, want %#v", got, []any{omitted})
	}
	trace, _ := d.callTool(t, "query_workflow", map[string]any{"target": "dev", "workflow_id": "order-child", "query_type": "__stack_trace"})["result"].([]any)
	if len(trace) != 1 || !strings.HasPrefix(fmt.Sprint(trace[0].(map[string]any)["value"]), "coroutine root [blocked on release.Receive]:\n") {
		t.Errorf("__stack_trace result = %#v, want waitForSignal blocked on release", trace)
	}

	paused := unique("query-paused")
	d.start(ctx, t, paused, nil, waitForSignal)
	if _, err := c.WorkflowService().PauseWorkflowExecution(ctx, &workflowservice.PauseWorkflowExecutionRequest{Namespace: "default", WorkflowId: paused, RequestId: paused}); err != nil {
		t.Fatal(err)
	}
	// A deadline shorter than callTimeout ends the wait for a worker sooner.
	shortDeadline := connect(t, d.configPath, t.Output(), func(s *toolServer) {
		s.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				ctx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				return next(ctx, method, req)
			}
		})
	})
	for _, tt := range []struct {
		session               *mcp.ClientSession
		workflowID, queryType string
		want                  map[string]any
	}{
		{d.session, "order-child", "no_such_query", map[string]any{"code": "invalid_argument", "message": "unknown queryType no_such_query. KnownQueryTypes=[__stack_trace __open_sessions __temporal_workflow_metadata greeting]", "retryable": false}},
		{d.session, paused, "__stack_trace", map[string]any{"code": "failed_precondition", "message": "the Temporal server rejected the query because the workflow run's status is Paused", "retryable": false}},
		{shortDeadline, "order-unpolled", "__stack_trace", map[string]any{"code": "timeout", "message": "timed out waiting for the Temporal server", "retryable": true}},
	} {
		res, err := tt.session.CallTool(ctx, &mcp.CallToolParams{Name: "query_workflow", Arguments: map[string]any{"target": "dev", "workflow_id": tt.workflowID, "query_type": tt.queryType}})
		if err != nil {
			t.Fatal(err)
		}
		if got := errorContent(t, res); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s on %s: error = %#v, want %#v", tt.queryType, tt.workflowID, got, tt.want)
		}
	}
}
