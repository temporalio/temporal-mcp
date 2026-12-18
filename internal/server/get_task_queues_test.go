package server

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/temporalio/temporal-mcp/internal/fixture"
)

func (d *devTest) waitForBacklog(t *testing.T, queue string, typ enumspb.TaskQueueType, n int64) {
	t.Helper()
	waitUntil(d.ctx, t, fmt.Sprintf("a backlog of %d on %s", n, queue), func() bool {
		resp, err := d.c.WorkflowService().DescribeTaskQueue(d.ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: d.namespace, TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, TaskQueueType: typ, ReportStats: true})
		if err != nil {
			t.Fatal(err)
		}
		return resp.GetStats().GetApproximateBacklogCount() == n
	})
}

func taskQueues(env map[string]any) []map[string]any {
	queues := []map[string]any{}
	for _, q := range env["result"].([]any) {
		queues = append(queues, q.(map[string]any))
	}
	return queues
}

func section(q map[string]any, typ string) map[string]any {
	s, _ := q[typ].(map[string]any)
	return s
}

func identities(s map[string]any) []string {
	ids := []string{}
	for _, p := range s["pollers"].([]any) {
		ids = append(ids, p.(map[string]any)["identity"].(string))
	}
	return ids
}

func TestGetTaskQueuesOnDevServer(t *testing.T) {
	d := useDevServer(t)
	tooLong := strings.Repeat("q", 1001)
	env, calls := d.callCounted(t, "get_task_queues", map[string]any{"target": "local", "task_queues": []any{fixture.TaskQueue, tooLong, "never-used"}})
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

	env, calls = d.callCounted(t, "get_task_queues", map[string]any{"target": "dev", "task_queues": []any{fixture.TaskQueue, fixture.TaskQueue}, "types": []any{"activity"}})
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
		d.records.Reset()
		if got := d.callToolError(t, "get_task_queues", map[string]any{"target": "down", "task_queues": []any{fixture.TaskQueue}}); got["code"] != "temporal_unavailable" || got["retryable"] != true || got["message"] != "task_queues[0]: could not connect to the Temporal server" {
			t.Errorf("error = %#v, want a retryable temporal_unavailable error naming task_queues[0]", got)
		}
		// Reading stops at the task queue's first type, so temporal_calls counts only that call's attempts.
		if calls := d.temporalCalls(t); calls != float64(1+len(retryDelays)) {
			t.Errorf("temporal_calls = %v, want %d", calls, 1+len(retryDelays))
		}
	})
}

func TestStuckWorkflow(t *testing.T) {
	d := useNamespace(t, nil)
	ctx, c := d.ctx, d.c
	w := fixture.NewStuckWorker(c)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	if err := fixture.StartStuckLedger(ctx, c); err != nil {
		t.Fatal(err)
	}
	d.waitForBacklog(t, fixture.LedgerTaskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, fixture.StuckLedgerActivities)
	ledger := taskQueues(d.callTool(t, "get_task_queues", map[string]any{"target": "dev", "task_queues": []any{fixture.LedgerTaskQueue}}))[0]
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

	env := d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": fixture.StuckLedgerWorkflowID, "order": "newest_first", "limit": 3})
	events := historyEvents(env)
	if got := typesOf(events); !slices.Equal(got, []string{"ActivityTaskScheduled", "ActivityTaskScheduled", "ActivityTaskScheduled"}) || env["next_call"] == nil {
		t.Fatalf("newest events = %v, next_call = %v; want three ActivityTaskScheduled and a next_call", got, env["next_call"])
	}
	for _, e := range events {
		if a := attributes(e); a["activity_type"].(map[string]any)["name"] != "FetchLedgerBatch" || a["task_queue"].(map[string]any)["name"] != fixture.LedgerTaskQueue {
			t.Errorf("event %v attributes = %#v, want a FetchLedgerBatch activity on %s", e["event_id"], a, fixture.LedgerTaskQueue)
		}
	}
}

func TestIncidentWindow(t *testing.T) {
	d := useNamespace(t, map[string]enumspb.IndexedValueType{"Domain": enumspb.INDEXED_VALUE_TYPE_KEYWORD})
	ctx, c := d.ctx, d.c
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
	d.waitForBacklog(t, fixture.PaymentsTaskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, 3)

	payments := func() map[string]any {
		return section(taskQueues(d.callTool(t, "get_task_queues", map[string]any{"target": "dev", "task_queues": []any{fixture.PaymentsTaskQueue}, "types": []any{"activity"}}))[0], "activity")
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
	for _, row := range d.callTool(t, "search_workflows", map[string]any{"target": "dev", "query": query})["result"].(map[string]any)["workflows"].([]any) {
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
	d.waitForBacklog(t, fixture.PaymentsTaskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, 0)
	if s := payments(); !slices.Contains(identities(s), fixture.RecoveryWorkerIdentity) || s["backlog_count"] != 0.0 {
		t.Errorf("payments activity section after recovery = %#v, want %s polling and no backlog", s, fixture.RecoveryWorkerIdentity)
	}

	events := historyEvents(d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "ledger-payments-recovered", "event_types": []any{"ActivityTaskScheduled", "ActivityTaskStarted"}}))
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

	events = historyEvents(d.callTool(t, "get_workflow_history", map[string]any{"target": "dev", "workflow_id": "ledger-payments-rejected", "event_types": []any{"failures"}}))
	if got := typesOf(events); !slices.Equal(got, []string{"ActivityTaskFailed", "WorkflowExecutionFailed"}) {
		t.Fatalf("failures = %v, want ActivityTaskFailed and WorkflowExecutionFailed", got)
	}
	if got := attributes(events[0])["failure"].(map[string]any)["application"]; !reflect.DeepEqual(got, map[string]any{"type": "LedgerWriteRejected", "non_retryable": true, "next_retry_delay": nil, "category": "Unspecified"}) {
		t.Errorf("ActivityTaskFailed application failure = %#v, want the non-retryable LedgerWriteRejected", got)
	}
}
