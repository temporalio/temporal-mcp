package server

import (
	"reflect"
	"testing"

	"github.com/temporalio/temporal-mcp/internal/fixture"
)

func TestListStartableWorkflowsOnDevServer(t *testing.T) {
	d := useDevServer(t)
	if got, want := d.callTool(t, "list_startable_workflows", map[string]any{"target": "dev-omit"}), map[string]any{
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
	if got := d.callTool(t, "list_startable_workflows", map[string]any{"target": "local"}); got["target"] != "dev" || !reflect.DeepEqual(got["result"], map[string]any{"workflows": []any{}}) {
		t.Errorf("local: structuredContent = %#v, want target dev and no workflows", got)
	}
}
