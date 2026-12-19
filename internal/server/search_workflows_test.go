package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/common/searchattribute/sadefs"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/fixture"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

type pagingWorkflowService struct {
	workflowservice.UnimplementedWorkflowServiceServer
	pageToken []byte
	mu        sync.Mutex
	gotTokens [][]byte
}

func (*pagingWorkflowService) GetSystemInfo(context.Context, *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{}, nil
}

func (f *pagingWorkflowService) ListWorkflowExecutions(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gotTokens = append(f.gotTokens, req.GetNextPageToken())
	resp := &workflowservice.ListWorkflowExecutionsResponse{Executions: []*workflowpb.WorkflowExecutionInfo{{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: "run"}}}}
	if len(req.GetNextPageToken()) == 0 {
		resp.NextPageToken = f.pageToken
	}
	return resp, nil
}

func TestSearchWorkflowsPageTokenSize(t *testing.T) {
	tests := []struct {
		name      string
		tokenSize int
		wantNext  bool
	}{
		{"token that fits", 3000, true},
		{"token too long to hand out", 3100, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &pagingWorkflowService{pageToken: bytes.Repeat([]byte{0xff}, tt.tokenSize)}
			ln := listen(t)
			serve(t, ln, fake)
			cfg := &config.Config{Targets: []config.Target{{Name: "a", Description: "x", Address: ln.Addr().String(), Namespace: "default"}}}
			clients, err := temporal.NewClients(cfg, "http", "test", "0", slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			ctx := temporal.WithTool(context.WithValue(t.Context(), targetsKey{}, []string{"a"}), "search_workflows", []string{workflowservice.WorkflowService_ListWorkflowExecutions_FullMethodName}, []string{"a"})
			search := searchWorkflows(cfg, clients, &searchAttributeNames{})
			_, env, err := search(ctx, nil, searchWorkflowsInput{Target: "a", PageSize: 25})
			if err != nil {
				t.Fatal(err)
			}
			if env.Complete || len(env.Result.Workflows) != 1 || (env.NextCall != nil) != tt.wantNext {
				t.Fatalf("complete = %v, %d workflows, next_call = %v; want false, 1 and a next_call: %v", env.Complete, len(env.Result.Workflows), env.NextCall, tt.wantNext)
			}
			if !tt.wantNext {
				return
			}
			_, env, err = search(ctx, nil, searchWorkflowsInput{Target: "a", PageSize: 25, Continuation: env.NextCall.Arguments["continuation"].(string)})
			if err != nil {
				t.Fatal(err)
			}
			if !env.Complete {
				t.Errorf("second page complete = false, want true")
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if len(fake.gotTokens) != 2 || !bytes.Equal(fake.gotTokens[1], fake.pageToken) {
				t.Errorf("Temporal got page tokens of lengths %d, want none and then the one it returned", len(fake.gotTokens))
			}
		})
	}
}

func TestSearchWorkflowsOnDevServer(t *testing.T) {
	d := useDevServer(t)
	ctx, c := d.ctx, d.c
	t.Run("pages through next_call", func(t *testing.T) {
		name, args := "search_workflows", map[string]any{"target": "local", "query": pagesQuery, "fields": []any{"workflow_id", "ExecutionStatus", "run_id", "OrderId"}, "page_size": 2}
		seen := map[string]bool{}
		for calls := 1; ; calls++ {
			env := d.callTool(t, name, args)
			for _, w := range env["result"].(map[string]any)["workflows"].([]any) {
				row := w.(map[string]any)
				id := row["workflow_id"].(string)
				want := map[string]any{"workflow_id": id, "run_id": row["run_id"], "ExecutionStatus": "Completed", "OrderId": id}
				if seen[id] || row["run_id"] == "" || !reflect.DeepEqual(row, want) {
					t.Errorf("row %#v: want %#v, once", row, want)
				}
				seen[id] = true
			}
			if env["complete"] == true {
				if env["next_call"] != nil {
					t.Errorf("next_call = %#v on the last page, want null", env["next_call"])
				}
				break
			}
			if calls == len(pages) {
				t.Fatalf("still not complete after %d pages of 2", calls)
			}
			next := env["next_call"].(map[string]any)
			name, args = next["name"].(string), next["arguments"].(map[string]any)
			if args["target"] != "dev" {
				t.Errorf("next_call target = %v, want the target's name, dev", args["target"])
			}
		}
		if len(seen) != len(pages) {
			t.Errorf("workflows = %v, want %v", seen, pages)
		}
	})

	t.Run("typed search attributes", func(t *testing.T) {
		res, err := d.session.CallTool(ctx, &mcp.CallToolParams{Name: "search_workflows", Arguments: map[string]any{
			"target": "dev",
			"query":  "WorkflowId = 'order-typed'",
			"fields": []any{"SaInt", "SaDouble", "SaBool", "SaKeyword", "SaText", "SaDatetime", "SaKeywordList"},
		}})
		if err != nil || res.IsError {
			t.Fatalf("search_workflows: %v %+v", err, res)
		}
		dec := json.NewDecoder(strings.NewReader(res.Content[0].(*mcp.TextContent).Text))
		dec.UseNumber()
		var env map[string]any
		if err := dec.Decode(&env); err != nil {
			t.Fatal(err)
		}
		got := env["result"].(map[string]any)["workflows"].([]any)[0].(map[string]any)
		delete(got, "workflow_id")
		delete(got, "run_id")
		// SQLite Visibility rounds SaInt's 9007199254740993 to 2^53, so expect what Visibility returns; get_workflows' test covers full precision.
		listed, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: "WorkflowId = 'order-typed'"})
		if err != nil || len(listed.GetExecutions()) != 1 {
			t.Fatalf("ListWorkflow: %v, %d executions", err, len(listed.GetExecutions()))
		}
		var saInt int64
		if err := converter.GetDefaultDataConverter().FromPayload(listed.GetExecutions()[0].GetSearchAttributes().GetIndexedFields()["SaInt"], &saInt); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{
			"SaInt":         json.Number(fmt.Sprint(saInt)),
			"SaDouble":      json.Number("1.5"),
			"SaBool":        true,
			"SaKeyword":     "k",
			"SaText":        "some text",
			"SaDatetime":    "2026-03-04T05:06:07Z",
			"SaKeywordList": []any{"a", "b"},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("search attributes = %#v, want %#v", got, want)
		}
	})

	t.Run("every core search attribute", func(t *testing.T) {
		// Temporal keeps these out of a run's search attribute map, so search_workflows must read each from the run or it comes back null.
		core := sadefs.System()
		env := d.callTool(t, "search_workflows", map[string]any{"target": "dev", "query": "WorkflowId IN ('order-completed', 'order-child')", "fields": slices.Collect(maps.Keys(core))})
		rows := map[string]map[string]any{}
		for _, w := range env["result"].(map[string]any)["workflows"].([]any) {
			rows[w.(map[string]any)["workflow_id"].(string)] = w.(map[string]any)
		}
		for name, typ := range core {
			set := false
			for id, row := range rows {
				if row[name] == nil {
					continue
				}
				set = true
				var ok bool
				switch typ {
				case enumspb.INDEXED_VALUE_TYPE_KEYWORD:
					_, ok = row[name].(string)
				case enumspb.INDEXED_VALUE_TYPE_INT:
					_, ok = row[name].(float64)
				case enumspb.INDEXED_VALUE_TYPE_DATETIME:
					s, _ := row[name].(string)
					_, err := time.Parse(time.RFC3339Nano, s)
					ok = err == nil
				}
				if !ok {
					t.Errorf("%s of %s = %#v, want a %s", name, id, row[name], typ)
				}
			}
			if !set {
				t.Errorf("%s is null on every run, want it read from the run", name)
			}
		}
		want := map[string]map[string]any{
			"order-completed": {"WorkflowId": "order-completed", "RunId": d.completed.GetRunID(), "WorkflowType": "OrderWorkflow", "ExecutionStatus": "Completed", "TaskQueue": fixture.TaskQueue,
				"ParentWorkflowId": nil, "ParentRunId": nil, "RootWorkflowId": "order-completed", "RootRunId": d.completed.GetRunID()},
			"order-child": {"WorkflowId": "order-child", "RunId": d.child.GetRunId(), "WorkflowType": "waitForSignal", "ExecutionStatus": "Running", "TaskQueue": fixture.TaskQueue,
				"ParentWorkflowId": "order-parent", "ParentRunId": d.parent.GetRunID(), "RootWorkflowId": "order-parent", "RootRunId": d.parent.GetRunID(),
				"CloseTime": nil, "ExecutionDuration": nil, "HistoryLength": nil, "HistorySizeBytes": nil, "StateTransitionCount": nil},
		}
		for id, attrs := range want {
			for name, v := range attrs {
				if got := rows[id][name]; got != v {
					t.Errorf("%s of %s = %#v, want %#v", name, id, got, v)
				}
			}
		}
	})

	t.Run("next_call when query is omitted", func(t *testing.T) {
		env := d.callTool(t, "search_workflows", map[string]any{"target": "local", "page_size": 2})
		next := env["next_call"].(map[string]any)
		d.callTool(t, next["name"].(string), next["arguments"].(map[string]any))
	})

	first := d.callTool(t, "search_workflows", map[string]any{"target": "dev", "query": pagesQuery, "page_size": 2})
	continuation := first["next_call"].(map[string]any)["arguments"].(map[string]any)["continuation"]
	errorTests := []struct {
		name          string
		tool          string
		args          map[string]any
		code          string
		messagePrefix string
	}{
		{"continuation for another query", "search_workflows", map[string]any{"target": "dev", "query": "WorkflowType = 'OrderWorkflow'", "continuation": continuation}, "continuation_invalid", "continuation is not one"},
		{"continuation for another target", "search_workflows", map[string]any{"target": "misconfigured", "query": pagesQuery, "continuation": continuation}, "continuation_invalid", "continuation is not one"},
		{"garbage continuation", "search_workflows", map[string]any{"target": "dev", "query": pagesQuery, "continuation": "not-a-continuation"}, "continuation_invalid", "continuation is not one"},
		{"oversized continuation", "search_workflows", map[string]any{"target": "dev", "query": pagesQuery, "continuation": strings.Repeat("A", 4097)}, "continuation_invalid", "continuation is not one"},
		{"fields the target lacks", "search_workflows", map[string]any{"target": "dev", "fields": []any{"NoSuchAttribute", "ExecutionStatus", "status", "SaInt", "TemporalNoSuchAttribute", "saInt"}}, "invalid_argument",
			`these fields are not search attributes on target dev: "NoSuchAttribute", "status", "TemporalNoSuchAttribute", "saInt"; call list_search_attributes for the target's search attributes`},
		{"unknown attribute in the query", "search_workflows", map[string]any{"target": "dev", "query": "NoSuchAttribute = 'x'"}, "invalid_query", "invalid query"},
		{"unknown attribute in a count", "count_workflows", map[string]any{"target": "dev", "query": "NoSuchAttribute = 'x'"}, "invalid_query", "invalid query"},
	}
	for _, tt := range errorTests {
		t.Run(tt.name, func(t *testing.T) {
			got := d.callToolError(t, tt.tool, tt.args)
			if msg, _ := got["message"].(string); got["code"] != tt.code || got["retryable"] != false || !strings.HasPrefix(msg, tt.messagePrefix) || msg == "" {
				t.Errorf("error = %#v, want code %s and a message starting %q", got, tt.code, tt.messagePrefix)
			}
		})
	}
}

func TestFieldsCheckedAgainstTheTargetsSearchAttributes(t *testing.T) {
	d := useNamespace(t, nil)
	ctx, c := d.ctx, d.c
	search := func(t *testing.T, target string, fields ...any) (*mcp.CallToolResult, float64) {
		t.Helper()
		d.records.Reset()
		res, err := d.session.CallTool(ctx, &mcp.CallToolParams{Name: "search_workflows", Arguments: map[string]any{"target": target, "fields": fields, "page_size": 1}})
		if err != nil {
			t.Fatal(err)
		}
		return res, d.temporalCalls(t)
	}
	// misconfigured's search attributes cannot be listed, so a core attribute passes without trying, and another
	// attribute runs the search unchecked after the failed listing.
	if _, calls := search(t, "misconfigured", "ExecutionStatus"); calls != 1 {
		t.Errorf("core attribute: temporal_calls = %v, want 1, the search alone", calls)
	}
	if _, calls := search(t, "misconfigured", "SaInt"); calls != 2 {
		t.Errorf("attribute on a target that cannot be listed: temporal_calls = %v, want 2, the failed list and the search", calls)
	}
	addSearchAttribute := func(t *testing.T, name string) {
		t.Helper()
		if _, err := c.OperatorService().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
			Namespace:        d.namespace,
			SearchAttributes: map[string]enumspb.IndexedValueType{name: enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		}); err != nil {
			t.Fatal(err)
		}
		for {
			listed, err := c.OperatorService().ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: d.namespace})
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := listed.GetCustomAttributes()[name]; ok {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("timed out waiting for %s to be listed", name)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	if res, _ := search(t, "dev", "status"); !res.IsError || errorContent(t, res)["code"] != "invalid_argument" {
		t.Errorf("attribute not added yet: isError = %v, want invalid_argument", res.IsError)
	}
	addSearchAttribute(t, "status")
	if res, calls := search(t, "dev", "status"); res.IsError || calls != 2 {
		t.Errorf("attribute added since the list: isError = %v, temporal_calls = %v; want the list and the search", res.IsError, calls)
	}
	if res, calls := search(t, "dev", "status"); res.IsError || calls != 1 {
		t.Errorf("attribute added since the list, again: isError = %v, temporal_calls = %v; want a search alone", res.IsError, calls)
	}
	addSearchAttribute(t, "type")
	d.callTool(t, "list_search_attributes", map[string]any{"target": "dev"})
	if res, calls := search(t, "dev", "type"); res.IsError || calls != 1 {
		t.Errorf("attribute added and then listed: isError = %v, temporal_calls = %v; want a search alone", res.IsError, calls)
	}
}
