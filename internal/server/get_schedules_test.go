package server

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/temporalio/temporal-mcp/internal/config"
)

// visibility answers ListWorkflowExecutions with pages of rows, leaving out a ContinuedAsNew row whose run the query
// does not name, as Visibility does for the queries of runStatuses.
type visibility struct {
	workflowservice.WorkflowServiceClient
	pages [][]*workflowpb.WorkflowExecutionInfo
}

func (v visibility) ListWorkflowExecutions(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest, _ ...grpc.CallOption) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	page, _ := strconv.Atoi(string(req.GetNextPageToken()))
	resp := &workflowservice.ListWorkflowExecutionsResponse{}
	if page+1 < len(v.pages) {
		resp.NextPageToken = []byte(strconv.Itoa(page + 1))
	}
	for _, r := range v.pages[page] {
		if r.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW || strings.Contains(req.GetQuery(), queryLiteral(r.GetExecution().GetRunId())) {
			resp.Executions = append(resp.Executions, r)
		}
	}
	return resp, nil
}

func TestRunStatuses(t *testing.T) {
	row := func(workflowID, runID string, started int64, status enumspb.WorkflowExecutionStatus) *workflowpb.WorkflowExecutionInfo {
		return &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID}, StartTime: timestamppb.New(time.Unix(started, 0)), Status: status}
	}
	action := func(workflowID, runID string) scheduleActionResult {
		return scheduleActionResult{StartWorkflowResult: execution{WorkflowID: workflowID, RunID: runID}}
	}
	svc := visibility{pages: [][]*workflowpb.WorkflowExecutionInfo{{
		row("new-run-not-visible", "n1", 10, enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW),
		row("new-run-on-next-page", "p1", 20, enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW),
		row("rerun-continued-as-new", "r1", 30, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED),
		row("rerun-continued-as-new", "r2", 40, enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW),
		row("rerun-continued-as-new", "r3", 41, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING),
	}, {
		row("new-run-on-next-page", "p2", 21, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED),
	}}}
	runs := [][]scheduleActionResult{{action("new-run-not-visible", "n1"), action("new-run-on-next-page", "p1"), action("rerun-continued-as-new", "r1"), action("rerun-continued-as-new", "r2")}}

	if err := runStatuses(t.Context(), &config.Target{}, svc, runs); err != nil {
		t.Fatal(err)
	}

	var got []string
	for _, a := range runs[0] {
		got = append(got, a.Status)
	}
	if want := []string{"Unknown", "Completed", "Completed", "Running"}; !slices.Equal(got, want) {
		t.Errorf("statuses = %q, want %q", got, want)
	}
}
