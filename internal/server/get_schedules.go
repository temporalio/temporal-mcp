// The get_schedules tool, which returns each schedule's timing, the workflow run it starts, its
// policies and state, and what it has done and will do.

package server

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/payload"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

type getSchedulesInput struct {
	Target      string   `json:"target" jsonschema:"the name or an alias of a target"`
	ScheduleIDs []string `json:"schedule_ids" jsonschema:"the IDs of the schedules to get"`
}

type scheduleEntry struct {
	ScheduleID string     `json:"schedule_id"`
	Schedule   *schedule  `json:"schedule"`
	Error      *toolError `json:"error"`
}

type schedule struct {
	Spec     scheduleSpec     `json:"spec"`
	Action   scheduleAction   `json:"action"`
	Policies schedulePolicies `json:"policies"`
	State    scheduleState    `json:"state"`
	Info     scheduleInfo     `json:"info"`
}

type scheduleSpec struct {
	StructuredCalendar        []calendarSpec `json:"structured_calendar"`
	Interval                  []intervalSpec `json:"interval"`
	ExcludeStructuredCalendar []calendarSpec `json:"exclude_structured_calendar"`
	StartTime                 *time.Time     `json:"start_time"`
	EndTime                   *time.Time     `json:"end_time"`
	Jitter                    *string        `json:"jitter"`
	TimezoneName              string         `json:"timezone_name"`
}

type calendarSpec struct {
	Second     []calendarRange `json:"second"`
	Minute     []calendarRange `json:"minute"`
	Hour       []calendarRange `json:"hour"`
	DayOfMonth []calendarRange `json:"day_of_month"`
	Month      []calendarRange `json:"month"`
	Year       []calendarRange `json:"year"`
	DayOfWeek  []calendarRange `json:"day_of_week"`
	Comment    string          `json:"comment"`
}

type calendarRange struct {
	Start int32 `json:"start"`
	End   int32 `json:"end"`
	Step  int32 `json:"step"`
}

type intervalSpec struct {
	Interval *string `json:"interval"`
	Phase    *string `json:"phase"`
}

type scheduleAction struct {
	WorkflowID               string                    `json:"workflow_id"`
	WorkflowType             string                    `json:"workflow_type"`
	TaskQueue                string                    `json:"task_queue"`
	Input                    []*payload.Field          `json:"input"`
	WorkflowExecutionTimeout *string                   `json:"workflow_execution_timeout"`
	WorkflowRunTimeout       *string                   `json:"workflow_run_timeout"`
	WorkflowTaskTimeout      *string                   `json:"workflow_task_timeout"`
	RetryPolicy              *retryPolicy              `json:"retry_policy"`
	Memo                     map[string]*payload.Field `json:"memo"`
	SearchAttributes         map[string]any            `json:"search_attributes"`
}

type retryPolicy struct {
	InitialInterval        *string  `json:"initial_interval"`
	BackoffCoefficient     float64  `json:"backoff_coefficient"`
	MaximumInterval        *string  `json:"maximum_interval"`
	MaximumAttempts        int32    `json:"maximum_attempts"`
	NonRetryableErrorTypes []string `json:"non_retryable_error_types"`
}

type schedulePolicies struct {
	OverlapPolicy          string  `json:"overlap_policy"`
	CatchupWindow          *string `json:"catchup_window"`
	PauseOnFailure         bool    `json:"pause_on_failure"`
	KeepOriginalWorkflowID bool    `json:"keep_original_workflow_id"`
}

type scheduleState struct {
	Paused           bool   `json:"paused"`
	Notes            string `json:"notes"`
	LimitedActions   bool   `json:"limited_actions"`
	RemainingActions int64  `json:"remaining_actions"`
}

type scheduleInfo struct {
	ActionCount         int64                  `json:"action_count"`
	MissedCatchupWindow int64                  `json:"missed_catchup_window"`
	OverlapSkipped      int64                  `json:"overlap_skipped"`
	BufferDropped       int64                  `json:"buffer_dropped"`
	RunningWorkflows    []execution            `json:"running_workflows"`
	RecentActions       []scheduleActionResult `json:"recent_actions"`
	FutureActionTimes   []time.Time            `json:"future_action_times"`
	CreateTime          *time.Time             `json:"create_time"`
	UpdateTime          *time.Time             `json:"update_time"`
}

type scheduleActionResult struct {
	ScheduleTime        *time.Time `json:"schedule_time"`
	ActualTime          *time.Time `json:"actual_time"`
	StartWorkflowResult execution  `json:"start_workflow_result"`
	StartWorkflowStatus string     `json:"start_workflow_status"`
}

func getSchedulesInputSchema() *jsonschema.Schema {
	schema := schemaFor[getSchedulesInput]("get_schedules", "input", nil)
	ids := schema.Properties["schedule_ids"]
	boundList(ids, ids.Items)
	return schema
}

func getSchedulesOutputSchema() *jsonschema.Schema {
	schema := schemaFor[envelope[[]scheduleEntry]]("get_schedules", "output", nil)
	schema.Properties["result"].Items.Properties["schedule"].Properties["info"].Properties["running_workflows"].MaxItems = new(maxListItems)
	return schema
}

func getSchedules(cfg *config.Config, clients *temporal.Clients, payloads *payload.Renderer) mcp.ToolHandlerFor[getSchedulesInput, envelope[[]scheduleEntry]] {
	return func(ctx context.Context, _ *mcp.CallToolRequest, in getSchedulesInput) (*mcp.CallToolResult, envelope[[]scheduleEntry], error) {
		var none envelope[[]scheduleEntry]
		t, err := lookupTarget(ctx, cfg, in.Target)
		if err != nil {
			return nil, none, err
		}
		svc := clients.Client(t.Name).WorkflowService()
		entries := make([]scheduleEntry, len(in.ScheduleIDs))
		batches := make([]*payload.Batch, len(in.ScheduleIDs))
		cuts := make([]bool, len(in.ScheduleIDs))
		if err := inParallel(ctx, len(in.ScheduleIDs), func(ctx context.Context, i int) error {
			batches[i] = payloads.Batch(t.Name)
			entries[i] = scheduleEntry{ScheduleID: in.ScheduleIDs[i]}
			s, err := readSchedule(ctx, t, svc, in.ScheduleIDs[i], batches[i])
			if err != nil {
				entries[i].Error, err = itemError(err, "schedule_ids", i)
				return err
			}
			// The schedule exists, so an error listing its running workflows fails the whole call, whatever its code.
			if s.Info.RunningWorkflows, cuts[i], err = runningWorkflows(ctx, t, svc, in.ScheduleIDs[i]); err != nil {
				if te := (*toolError)(nil); errors.As(err, &te) {
					te.Message = "listing its running workflows: " + te.Message
				}
				return callError(err, "schedule_ids", i)
			}
			entries[i].Schedule = s
			return nil
		}); err != nil {
			return nil, none, err
		}
		var unconfirmed []*scheduleActionResult
		for _, e := range entries {
			if e.Schedule == nil {
				continue
			}
			for i, a := range e.Schedule.Info.RecentActions {
				if !slices.ContainsFunc(e.Schedule.Info.RunningWorkflows, func(r execution) bool { return r.WorkflowID == a.StartWorkflowResult.WorkflowID }) {
					unconfirmed = append(unconfirmed, &e.Schedule.Info.RecentActions[i])
				}
			}
		}
		if err := resolveRunning(ctx, t, svc, unconfirmed); err != nil {
			return nil, none, err
		}
		batch := payloads.Batch(t.Name)
		for _, b := range batches {
			batch.Append(b)
		}
		if err := batch.Render(ctx); err != nil {
			return nil, none, err
		}
		return nil, envelope[[]scheduleEntry]{Target: &t.Name, Result: entries, Complete: !slices.Contains(cuts, true)}, nil
	}
}

// readSchedule returns the schedule with the given ID, without its running workflows, which runningWorkflows lists.
func readSchedule(ctx context.Context, t *config.Target, svc workflowservice.WorkflowServiceClient, id string, batch *payload.Batch) (*schedule, error) {
	desc, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.DescribeScheduleResponse, error) {
		return svc.DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: t.Namespace, ScheduleId: id}, opts...)
	})
	if err != nil {
		return nil, err
	}
	sched, info := desc.GetSchedule(), desc.GetInfo()
	spec, start, policies, state := sched.GetSpec(), sched.GetAction().GetStartWorkflow(), sched.GetPolicies(), sched.GetState()
	sa, err := searchAttributes(start.GetSearchAttributes())
	if err != nil {
		return nil, err
	}
	s := &schedule{
		Spec: scheduleSpec{
			StructuredCalendar:        calendarSpecs(spec.GetStructuredCalendar()),
			Interval:                  []intervalSpec{},
			ExcludeStructuredCalendar: calendarSpecs(spec.GetExcludeStructuredCalendar()),
			StartTime:                 timeOf(spec.GetStartTime()),
			EndTime:                   timeOf(spec.GetEndTime()),
			Jitter:                    durationOf(spec.GetJitter()),
			TimezoneName:              spec.GetTimezoneName(),
		},
		Action: scheduleAction{
			WorkflowID:               start.GetWorkflowId(),
			WorkflowType:             start.GetWorkflowType().GetName(),
			TaskQueue:                start.GetTaskQueue().GetName(),
			Input:                    batch.AddAll(start.GetInput()),
			WorkflowExecutionTimeout: durationOf(start.GetWorkflowExecutionTimeout()),
			WorkflowRunTimeout:       durationOf(start.GetWorkflowRunTimeout()),
			WorkflowTaskTimeout:      durationOf(start.GetWorkflowTaskTimeout()),
			Memo:                     payloadMap(start.GetMemo(), batch),
			SearchAttributes:         sa,
		},
		Policies: schedulePolicies{
			OverlapPolicy:          policies.GetOverlapPolicy().String(),
			CatchupWindow:          durationOf(policies.GetCatchupWindow()),
			PauseOnFailure:         policies.GetPauseOnFailure(),
			KeepOriginalWorkflowID: policies.GetKeepOriginalWorkflowId(),
		},
		State: scheduleState{Paused: state.GetPaused(), Notes: state.GetNotes(), LimitedActions: state.GetLimitedActions(), RemainingActions: state.GetRemainingActions()},
		Info: scheduleInfo{
			ActionCount:         info.GetActionCount(),
			MissedCatchupWindow: info.GetMissedCatchupWindow(),
			OverlapSkipped:      info.GetOverlapSkipped(),
			BufferDropped:       info.GetBufferDropped(),
			RecentActions:       actionResults(info.GetRecentActions()),
			FutureActionTimes:   []time.Time{},
			CreateTime:          timeOf(info.GetCreateTime()),
			UpdateTime:          timeOf(info.GetUpdateTime()),
		},
	}
	for _, i := range spec.GetInterval() {
		s.Spec.Interval = append(s.Spec.Interval, intervalSpec{Interval: durationOf(i.GetInterval()), Phase: durationOf(i.GetPhase())})
	}
	if r := start.GetRetryPolicy(); r != nil {
		s.Action.RetryPolicy = &retryPolicy{
			InitialInterval:        durationOf(r.GetInitialInterval()),
			BackoffCoefficient:     r.GetBackoffCoefficient(),
			MaximumInterval:        durationOf(r.GetMaximumInterval()),
			MaximumAttempts:        r.GetMaximumAttempts(),
			NonRetryableErrorTypes: append([]string{}, r.GetNonRetryableErrorTypes()...),
		}
	}
	for _, ts := range info.GetFutureActionTimes() {
		s.Info.FutureActionTimes = append(s.Info.FutureActionTimes, ts.AsTime())
	}
	return s, nil
}

// runningWorkflows returns up to maxListItems of the runs, newest first, that Visibility shows running with
// TemporalScheduledById set to the schedule ID id, and whether it left any out. It reads Visibility because
// DescribeSchedule's running_workflows leaves out the runs that overlap under the AllowAll overlap policy, and gives a
// workflow's first run ID after it retries or continues as new.
func runningWorkflows(ctx context.Context, t *config.Target, svc workflowservice.WorkflowServiceClient, id string) ([]execution, bool, error) {
	running, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.ListWorkflowExecutionsResponse, error) {
		return svc.ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: t.Namespace,
			PageSize:  maxListItems + 1,
			Query:     "TemporalScheduledById = " + queryLiteral(id) + " AND ExecutionStatus = 'Running'",
		}, opts...)
	})
	if err != nil {
		return nil, false, err
	}
	out := []execution{}
	executions := running.GetExecutions()
	for _, e := range executions[:min(len(executions), maxListItems)] {
		out = append(out, execution{WorkflowID: e.GetExecution().GetWorkflowId(), RunID: e.GetExecution().GetRunId()})
	}
	return out, len(executions) > maxListItems || len(running.GetNextPageToken()) > 0, nil
}

func actionResults(actions []*schedulepb.ScheduleActionResult) []scheduleActionResult {
	out := []scheduleActionResult{}
	for _, a := range actions {
		out = append(out, scheduleActionResult{
			ScheduleTime:        timeOf(a.GetScheduleTime()),
			ActualTime:          timeOf(a.GetActualTime()),
			StartWorkflowResult: execution{WorkflowID: a.GetStartWorkflowResult().GetWorkflowId(), RunID: a.GetStartWorkflowResult().GetRunId()},
			StartWorkflowStatus: a.GetStartWorkflowStatus().String(),
		})
	}
	return out
}

// resolveRunning replaces each Running status in actions with the status of the latest run of its workflow, read from
// one Visibility list of their workflows' runs that leaves out those that continued as new, since each has a later run.
func resolveRunning(ctx context.Context, t *config.Target, svc workflowservice.WorkflowServiceClient, actions []*scheduleActionResult) error {
	running := enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING.String()
	actions = slices.DeleteFunc(slices.Clone(actions), func(a *scheduleActionResult) bool { return a.StartWorkflowStatus != running })
	if len(actions) == 0 {
		return nil
	}
	ids := make([]string, len(actions))
	for i, a := range actions {
		ids[i] = queryLiteral(a.StartWorkflowResult.WorkflowID)
	}
	query := "WorkflowId IN (" + strings.Join(ids, ", ") + ") AND ExecutionStatus != 'ContinuedAsNew'"
	latest := map[string]*workflowpb.WorkflowExecutionInfo{}
	var token []byte
	for {
		resp, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.ListWorkflowExecutionsResponse, error) {
			return svc.ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: t.Namespace, NextPageToken: token, Query: query}, opts...)
		})
		if err != nil {
			return err
		}
		for _, e := range resp.GetExecutions() {
			id := e.GetExecution().GetWorkflowId()
			if l := latest[id]; l == nil || e.GetStartTime().AsTime().After(l.GetStartTime().AsTime()) {
				latest[id] = e
			}
		}
		if token = resp.GetNextPageToken(); len(token) == 0 {
			break
		}
	}
	for _, a := range actions {
		if e := latest[a.StartWorkflowResult.WorkflowID]; e != nil {
			a.StartWorkflowStatus = e.GetStatus().String()
		}
	}
	return nil
}

// queryLiteral returns s as a string literal of a Visibility query, escaped so that s cannot end it.
func queryLiteral(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}

func calendarSpecs(specs []*schedulepb.StructuredCalendarSpec) []calendarSpec {
	out := []calendarSpec{}
	for _, c := range specs {
		out = append(out, calendarSpec{
			Second:     calendarRanges(c.GetSecond()),
			Minute:     calendarRanges(c.GetMinute()),
			Hour:       calendarRanges(c.GetHour()),
			DayOfMonth: calendarRanges(c.GetDayOfMonth()),
			Month:      calendarRanges(c.GetMonth()),
			Year:       calendarRanges(c.GetYear()),
			DayOfWeek:  calendarRanges(c.GetDayOfWeek()),
			Comment:    c.GetComment(),
		})
	}
	return out
}

func calendarRanges(ranges []*schedulepb.Range) []calendarRange {
	out := []calendarRange{}
	for _, r := range ranges {
		out = append(out, calendarRange{Start: r.GetStart(), End: r.GetEnd(), Step: r.GetStep()})
	}
	return out
}

func durationOf(d *durationpb.Duration) *string {
	if d == nil {
		return nil
	}
	return new(durationString(d))
}
