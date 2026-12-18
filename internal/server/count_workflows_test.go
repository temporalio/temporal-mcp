package server

import (
	"reflect"
	"testing"

	"go.temporal.io/api/workflowservice/v1"

	"github.com/temporalio/temporal-mcp/internal/fixture"
)

func TestCountWorkflowsOnDevServer(t *testing.T) {
	d := useDevServer(t)
	env := d.callTool(t, "count_workflows", map[string]any{"target": "dev", "query": pagesQuery})
	if want := map[string]any{"count": float64(len(pages)), "groups": []any{}}; !reflect.DeepEqual(env["result"], want) || env["complete"] != true {
		t.Errorf("envelope = %#v, want result %#v and complete true", env, want)
	}
	env = d.callTool(t, "count_workflows", map[string]any{"target": "dev", "query": "WorkflowId IN ('order-88231', 'order-completed', 'order-running', 'order-terminated', 'order-canceled')", "group_by": "ExecutionStatus"})
	result := env["result"].(map[string]any)
	groups := map[any]any{}
	for _, g := range result["groups"].([]any) {
		groups[g.(map[string]any)["value"]] = g.(map[string]any)["count"]
	}
	want := map[any]any{"Failed": 1.0, "Completed": 1.0, "Running": 1.0, "Terminated": 1.0, "Canceled": 1.0}
	if result["count"] != 5.0 || !reflect.DeepEqual(groups, want) {
		t.Errorf("result = %#v, want count 5 and groups %v", result, want)
	}
	own := useNamespace(t, nil)
	for _, id := range pages {
		own.start(own.ctx, t, id, nil, fixture.OrderWorkflow, fixture.OrderInput{OrderID: id})
	}
	terminated := pages[:2]
	for _, id := range terminated {
		if err := own.c.TerminateWorkflow(own.ctx, id, "", "stopped by test"); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(own.ctx, t, "Visibility to show the seeded runs", func() bool {
		total, err := own.c.CountWorkflow(own.ctx, &workflowservice.CountWorkflowExecutionsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		closed, err := own.c.CountWorkflow(own.ctx, &workflowservice.CountWorkflowExecutionsRequest{Query: "ExecutionStatus = 'Terminated'"})
		if err != nil {
			t.Fatal(err)
		}
		return total.GetCount() == int64(len(pages)) && closed.GetCount() == int64(len(terminated))
	})
	all := own.callTool(t, "count_workflows", map[string]any{"target": "local"})["result"].(map[string]any)
	byStatus := own.callTool(t, "count_workflows", map[string]any{"target": "local", "group_by": "ExecutionStatus"})["result"].(map[string]any)
	sum := 0.0
	for _, g := range byStatus["groups"].([]any) {
		sum += g.(map[string]any)["count"].(float64)
	}
	if all["count"].(float64) < float64(len(pages)) || byStatus["count"] != all["count"] || sum != all["count"] {
		t.Errorf("without a query: count = %v, grouped count = %v with groups summing to %v; want every run, in both", all["count"], byStatus["count"], sum)
	}
}
