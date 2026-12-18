package server

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/temporal-mcp/internal/fixture"
)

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

func TestGetWorkflowHistoryOnDevServer(t *testing.T) {
	d := useDevServer(t)
	ctx, c := d.ctx, d.c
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
		env := d.callTool(t, "get_workflow_history", map[string]any{"target": "local", "workflow_id": "order-88231", "event_types": []any{"failures"}})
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
		env := d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "continue-once", "order": "newest_first", "limit": 1})
		if run, got := env["result"].(map[string]any)["run_id"], typesOf(historyEvents(env)); run != d.latestRunID || !slices.Equal(got, []string{"WorkflowExecutionCompleted"}) {
			t.Errorf("run_id = %v, event types = %v; want run %s and its WorkflowExecutionCompleted", run, got, d.latestRunID)
		}
	})

	t.Run("attributes", func(t *testing.T) {
		events := historyEvents(d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "event_range": map[string]any{"last": scheduledID}}))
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
		a := attributes(historyEvents(d.callTool(t, "get_workflow_history", map[string]any{"target": "dev-omit", "workflow_id": "order-88231", "limit": 1}))[0])
		stored := d.encode(t, fixture.OrderInput{OrderID: "88231", CatalogShouldFail: true, RetryIntervalSeconds: 1})
		omitted := map[string]any{"handling": "omitted", "reason": "payload_handling", "encoding": "binary/zlib", "size_bytes": float64(len(stored.GetData()))}
		if !reflect.DeepEqual(a["input"], []any{omitted}) || !reflect.DeepEqual(a["search_attributes"], map[string]any{"OrderId": "88231"}) {
			t.Errorf("first event's input = %#v, search_attributes = %#v; want the input omitted with its encoding and size, and the search attributes decoded", a["input"], a["search_attributes"])
		}
	})

	t.Run("nexus links", func(t *testing.T) {
		hc, err := client.NewClientFromExisting(c, client.Options{Namespace: handlerNamespace, DataConverter: d.encoded.DataConverter})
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
		handled := d.callTool(t, "get_workflow_history", map[string]any{"target": "dev-handler", "workflow_id": "greet-ada", "event_types": []any{"WorkflowExecutionStarted"}})
		events := historyEvents(d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "greet-caller", "event_types": []any{"WorkflowExecutionStarted", "NexusOperationStarted"}}))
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
		for _, e := range historyEvents(d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "run_id": d.failed.GetRunID(), "limit": 100})) {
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
			args := map[string]any{"target": "dev", "workflow_id": "order-88231", "run_id": d.failed.GetRunID(), "order": tt.order, "limit": 100}
			if len(bounds) > 0 {
				args["event_range"] = bounds
			}
			if len(window) > 0 {
				args["time_range"] = window
			}
			if tt.eventTypes != nil {
				args["event_types"] = tt.eventTypes
			}
			env := d.callTool(t, "get_workflow_history", args)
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
		events, calls := d.pageThrough(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "limit": 1})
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
		workflowID := unique("order-signaled")
		if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID, TaskQueue: "unpolled-signals"}, waitForSignal); err != nil {
			t.Fatal(err)
		}
		want := []float64{}
		for i := range 60 {
			if err := c.SignalWorkflow(ctx, workflowID, "", "note", i); err != nil {
				t.Fatal(err)
			}
			want = append(want, float64(i+3))
		}
		events, calls := d.pageThrough(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": workflowID, "event_types": []any{"WorkflowExecutionSignaled"}, "limit": 100})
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
			events, calls := d.pageThrough(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": workflowID, "time_range": window, "order": order, "limit": 100})
			if got := ids(events); !slices.Equal(got, want) || len(calls) < 2 {
				t.Errorf("%s: event IDs = %v over %d calls, want %v over at least 2", order, got, len(calls), want)
			}
		}
	})

	t.Run("newest first continues from the last event it returned", func(t *testing.T) {
		workflowID := unique("order-signaled-newest")
		if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID, TaskQueue: "unpolled-signals"}, waitForSignal); err != nil {
			t.Fatal(err)
		}
		for range 4 {
			if err := c.SignalWorkflow(ctx, workflowID, "", "note", nil); err != nil {
				t.Fatal(err)
			}
		}
		args := map[string]any{"target": "dev", "workflow_id": workflowID, "event_types": []any{"WorkflowExecutionSignaled"}, "order": "newest_first", "limit": 1}
		env := d.callTool(t, "get_workflow_history", args)
		next, _ := env["next_call"].(map[string]any)
		if got := ids(historyEvents(env)); !slices.Equal(got, []float64{6}) || next == nil {
			t.Fatalf("first call: event IDs = %v, next_call = %v; want [6] and a next_call", got, env["next_call"])
		}
		for range 10 {
			if err := c.SignalWorkflow(ctx, workflowID, "", "note", nil); err != nil {
				t.Fatal(err)
			}
		}
		events, _ := d.pageThrough(t, next["name"].(string), next["arguments"].(map[string]any))
		if got := ids(events); !slices.Equal(got, []float64{5, 4, 3}) {
			t.Errorf("event IDs after the first call = %v, want [5 4 3]: each event once, newest first, none that arrived later", got)
		}
	})

	first := d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "limit": 1})
	continuation := first["next_call"].(map[string]any)["arguments"].(map[string]any)["continuation"]
	second := d.callTool(t, "get_workflow_history", first["next_call"].(map[string]any)["arguments"].(map[string]any))
	secondContinuation := second["next_call"].(map[string]any)["arguments"].(map[string]any)["continuation"].(string)
	damaged := secondContinuation[:len(secondContinuation)-4]
	windowed := d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "order-88231", "time_range": map[string]any{"before": "2999-01-01T00:00:00Z"}, "limit": 1})
	search := d.callTool(t, "search_workflows", map[string]any{"target": "dev", "query": pagesQuery, "page_size": 2})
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
		{"continuation for another filter", map[string]any{"run_id": d.failed.GetRunID(), "event_types": []any{"failures"}, "continuation": continuation}, "continuation_invalid", invalid},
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
			got := d.callToolError(t, "get_workflow_history", args)
			if msg, _ := got["message"].(string); got["code"] != tt.code || msg == "" || tt.message != "" && msg != tt.message {
				t.Errorf("error = %#v, want code %s and message %q", got, tt.code, tt.message)
			}
		})
	}
}

func TestNonDeterminismPopulation(t *testing.T) {
	d := useDevServer(t)
	failures := func(t *testing.T, id string) []map[string]any {
		t.Helper()
		env := d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": id, "event_types": []any{"failures"}})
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
	newest := historyEvents(d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "nde-affected", "event_types": []any{"failures"}, "order": "newest_first", "limit": 1}))
	if len(newest) != 1 || newest[0]["event_id"] != affected[0]["event_id"] {
		t.Errorf("newest failure = %#v, want event %v", newest, affected[0]["event_id"])
	}
	for _, id := range []string{"nde-clean", "nde-unexposed"} {
		if got := failures(t, id); len(got) != 0 {
			t.Errorf("%s failures = %v, want none", id, typesOf(got))
		}
	}
}
