// The query_workflow tool, which runs a query handler on a workflow run and returns its result.

package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	commonpb "go.temporal.io/api/common/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/payload"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

type queryWorkflowInput struct {
	Target string `json:"target" jsonschema:"the name or an alias of a target"`
	workflowRef
	QueryType string `json:"query_type" jsonschema:"the name of the query handler to run, such as __stack_trace"`
	Input     []any  `json:"input,omitempty" jsonschema:"the query's arguments, in order, as JSON values"`
}

func queryWorkflow(cfg *config.Config, clients *temporal.Clients, payloads *payload.Renderer) mcp.ToolHandlerFor[queryWorkflowInput, envelope[[]*payload.Field]] {
	return func(ctx context.Context, req *mcp.CallToolRequest, in queryWorkflowInput) (*mcp.CallToolResult, envelope[[]*payload.Field], error) {
		var none envelope[[]*payload.Field]
		t, err := lookupTarget(ctx, cfg, in.Target)
		if err != nil {
			return nil, none, err
		}
		input, err := encodeInput(ctx, req, payloads, t)
		if err != nil {
			return nil, none, &toolError{Code: "encode_failed", Message: "input was not encoded: " + err.Error(), cause: err}
		}
		resp, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.QueryWorkflowResponse, error) {
			return clients.Client(t.Name).WorkflowService().QueryWorkflow(ctx, &workflowservice.QueryWorkflowRequest{
				Namespace: t.Namespace,
				Execution: &commonpb.WorkflowExecution{WorkflowId: in.WorkflowID, RunId: in.RunID},
				Query:     &querypb.WorkflowQuery{QueryType: in.QueryType, QueryArgs: &commonpb.Payloads{Payloads: input}},
			}, opts...)
		})
		if err != nil {
			var te *toolError
			var qf *serviceerror.QueryFailed
			if errors.As(err, &te) && errors.As(te.cause, &qf) && qf.Failure.GetEncodedAttributes() != nil {
				f := newFailureMessage(qf.Failure, 0)
				batch := payloads.Batch(t.Name)
				field := batch.Add(f.encoded)
				if err := batch.Render(ctx); err != nil {
					return nil, none, err
				}
				f.setMessage(field, t.PayloadRedactionServer != "")
				te.Message = f.Message
			}
			return nil, none, err
		}
		if rejected := resp.GetQueryRejected(); rejected != nil {
			return nil, none, &toolError{Code: "failed_precondition", Message: fmt.Sprintf("the Temporal server rejected the query because the workflow run's status is %s", rejected.GetStatus())}
		}
		batch := payloads.Batch(t.Name)
		result := batch.AddAll(resp.GetQueryResult())
		if err := batch.Render(ctx); err != nil {
			return nil, none, err
		}
		return nil, envelope[[]*payload.Field]{Target: &t.Name, Result: result, Complete: true}, nil
	}
}
