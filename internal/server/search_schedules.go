// The search_schedules tool, which returns one page of the schedules that match a Visibility
// query, and the continuation that asks for the next page.

package server

import (
	"context"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

type searchSchedulesInput struct {
	Target       string `json:"target" jsonschema:"the name or an alias of a target"`
	Query        string `json:"query,omitempty" jsonschema:"a Visibility query on ScheduleId, TemporalSchedulePaused or the schedule's own custom search attributes, such as TemporalSchedulePaused = true; omit it for every schedule"`
	PageSize     int    `json:"page_size,omitempty" jsonschema:"the most schedules to return"`
	Continuation string `json:"continuation,omitempty" jsonschema:"the continuation from the next_call of the previous page"`
}

type scheduleSearch struct {
	Schedules []scheduleMatch `json:"schedules"`
}

type scheduleMatch struct {
	ScheduleID         string                `json:"schedule_id"`
	WorkflowType       string                `json:"workflow_type"`
	Paused             bool                  `json:"paused"`
	Notes              string                `json:"notes"`
	NextActionTime     *time.Time            `json:"next_action_time"`
	LatestAction       *scheduleActionResult `json:"latest_action"`
	RecentActionCounts map[string]int        `json:"recent_action_counts"`
	OldestActionTime   *time.Time            `json:"oldest_action_time"`
}

func searchSchedulesInputSchema() *jsonschema.Schema {
	schema := schemaFor[searchSchedulesInput]("search_schedules", "input", nil)
	boundPageSize(schema.Properties["page_size"])
	return schema
}

func searchSchedules(cfg *config.Config, clients *temporal.Clients) mcp.ToolHandlerFor[searchSchedulesInput, envelope[scheduleSearch]] {
	return func(ctx context.Context, _ *mcp.CallToolRequest, in searchSchedulesInput) (*mcp.CallToolResult, envelope[scheduleSearch], error) {
		var none envelope[scheduleSearch]
		t, err := lookupTarget(ctx, cfg, in.Target)
		if err != nil {
			return nil, none, err
		}
		var pageToken []byte
		if in.Continuation != "" {
			if pageToken, err = decodeContinuation(in.Continuation, "search_schedules", t.Name, in.Query); err != nil {
				return nil, none, err
			}
		}
		svc := clients.Client(t.Name).WorkflowService()
		resp, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.ListSchedulesResponse, error) {
			return svc.ListSchedules(ctx, &workflowservice.ListSchedulesRequest{
				Namespace:       t.Namespace,
				MaximumPageSize: int32(in.PageSize),
				NextPageToken:   pageToken,
				Query:           in.Query,
			}, opts...)
		})
		if err != nil {
			if in.Continuation != "" {
				return nil, none, continuationError(err, "search_schedules")
			}
			return nil, none, queryError(err, "")
		}
		recent := make([][]scheduleActionResult, len(resp.GetSchedules()))
		var actions []*scheduleActionResult
		for i, s := range resp.GetSchedules() {
			recent[i] = actionResults(s.GetInfo().GetRecentActions())
			for j := range recent[i] {
				actions = append(actions, &recent[i][j])
			}
		}
		if err := resolveRunning(ctx, t, svc, actions); err != nil {
			return nil, none, err
		}
		out := envelope[scheduleSearch]{Target: &t.Name, Result: scheduleSearch{Schedules: []scheduleMatch{}}, Complete: len(resp.GetNextPageToken()) == 0}
		for i, s := range resp.GetSchedules() {
			info := s.GetInfo()
			entry := scheduleMatch{ScheduleID: s.GetScheduleId(), WorkflowType: info.GetWorkflowType().GetName(), Paused: info.GetPaused(), Notes: info.GetNotes(), RecentActionCounts: map[string]int{}}
			if times := info.GetFutureActionTimes(); len(times) > 0 {
				entry.NextActionTime = timeOf(times[0])
			}
			if n := len(recent[i]); n > 0 {
				entry.LatestAction, entry.OldestActionTime = &recent[i][n-1], recent[i][0].ActualTime
			}
			for _, a := range recent[i] {
				entry.RecentActionCounts[a.StartWorkflowStatus]++
			}
			out.Result.Schedules = append(out.Result.Schedules, entry)
		}
		if !out.Complete {
			continuation, ok := encodeContinuation(resp.GetNextPageToken(), "search_schedules", t.Name, in.Query)
			if !ok {
				return nil, out, nil
			}
			out.NextCall = &nextCall{Name: "search_schedules", Arguments: map[string]any{"target": t.Name, "query": in.Query, "page_size": in.PageSize, "continuation": continuation}}
		}
		return nil, out, nil
	}
}
