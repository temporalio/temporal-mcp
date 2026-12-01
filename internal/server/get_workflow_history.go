// The get_workflow_history tool, which returns the events of a workflow run's history that
// match its filters, a bounded number at a time, and the continuation that asks for the rest.

package server

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/payload"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

const maxHistoryPages = 10

type getWorkflowHistoryInput struct {
	Target string `json:"target" jsonschema:"the name or an alias of a target"`
	workflowRef
	EventTypes   []string    `json:"event_types,omitempty" jsonschema:"the event types to return, named as in event_type (such as ActivityTaskFailed), or the category failures (every event type ending in Failed or TimedOut); every event type if omitted"`
	EventRange   *eventRange `json:"event_range,omitempty" jsonschema:"the event IDs to return, inclusive"`
	TimeRange    *timeRange  `json:"time_range,omitempty" jsonschema:"the event times to return, inclusive"`
	Order        string      `json:"order,omitempty" jsonschema:"oldest_first or newest_first"`
	Limit        int         `json:"limit,omitempty" jsonschema:"the most events to return"`
	Continuation string      `json:"continuation,omitempty" jsonschema:"the continuation from the next_call of the previous call"`
}

type eventRange struct {
	First int64 `json:"first,omitempty" jsonschema:"the lowest event ID to return, in either order; the run's first event if omitted"`
	Last  int64 `json:"last,omitempty" jsonschema:"the highest event ID to return, in either order; the run's last event if omitted"`
}

type timeRange struct {
	After  string `json:"after,omitempty" jsonschema:"the earliest event_time to return, as an RFC 3339 timestamp such as 2026-01-02T15:04:05Z; no earliest if omitted"`
	Before string `json:"before,omitempty" jsonschema:"the latest event_time to return, as an RFC 3339 timestamp; no latest if omitted"`
}

type workflowHistory struct {
	WorkflowID string         `json:"workflow_id"`
	RunID      string         `json:"run_id"`
	Events     []historyEvent `json:"events"`
}

type historyEvent struct {
	EventID    int64            `json:"event_id"`
	EventTime  *time.Time       `json:"event_time"`
	EventType  string           `json:"event_type"`
	Attributes map[string]any   `json:"attributes"`
	Links      []map[string]any `json:"links"`
}

func getWorkflowHistoryInputSchema() *jsonschema.Schema {
	schema := schemaFor[getWorkflowHistoryInput]("get_workflow_history", "input", nil)
	order := schema.Properties["order"]
	order.Enum, order.Default = []any{"oldest_first", "newest_first"}, json.RawMessage(`"oldest_first"`)
	boundPageSize(schema.Properties["limit"])
	for _, id := range schema.Properties["event_range"].Properties {
		id.Minimum, id.Maximum = new(1.0), new(float64(maxJSONInteger))
	}
	return schema
}

func getWorkflowHistory(cfg *config.Config, clients *temporal.Clients, payloads *payload.Renderer) mcp.ToolHandlerFor[getWorkflowHistoryInput, envelope[workflowHistory]] {
	return func(ctx context.Context, _ *mcp.CallToolRequest, in getWorkflowHistoryInput) (*mcp.CallToolResult, envelope[workflowHistory], error) {
		var none envelope[workflowHistory]
		t, err := lookupTarget(ctx, cfg, in.Target)
		if err != nil {
			return nil, none, err
		}
		types, err := eventTypes(in.EventTypes)
		if err != nil {
			return nil, none, err
		}
		r := eventRange{}
		if in.EventRange != nil {
			r = *in.EventRange
		}
		if r.Last != 0 && r.Last < r.First {
			return nil, none, &toolError{Code: "invalid_argument", Message: "event_range: last must not be less than first"}
		}
		tr := timeRange{}
		if in.TimeRange != nil {
			tr = *in.TimeRange
		}
		from, fromErr := time.Parse(time.RFC3339, tr.After)
		to, toErr := time.Parse(time.RFC3339, tr.Before)
		if tr.After != "" && fromErr != nil || tr.Before != "" && toErr != nil {
			return nil, none, &toolError{Code: "invalid_argument", Message: "time_range: after and before must be RFC 3339 timestamps, such as 2026-01-02T15:04:05Z"}
		}
		if tr.Before != "" && to.Before(from) {
			return nil, none, &toolError{Code: "invalid_argument", Message: "time_range: before must not be earlier than after"}
		}
		svc := clients.Client(t.Name).WorkflowService()
		runID, err := resolveRunID(ctx, t, svc, in.workflowRef)
		if err != nil {
			return nil, none, err
		}
		binding := []string{t.Name, in.WorkflowID, runID, in.Order, fmt.Sprint(slices.Sorted(maps.Keys(types))), strconv.FormatInt(r.First, 10), strconv.FormatInt(r.Last, 10), from.UTC().Format(time.RFC3339Nano), to.UTC().Format(time.RFC3339Nano)}
		// A position is the ID of the last event returned, or 0 if none was, and then the token of the page to read. Every
		// page skips events up to that ID: a newest_first read without a token starts again at the run's latest event.
		var after int64
		var token []byte
		if in.Continuation != "" {
			position, err := decodeContinuation(in.Continuation, "get_workflow_history", binding...)
			if err != nil {
				return nil, none, err
			}
			id, n := binary.Uvarint(position)
			if n <= 0 {
				return nil, none, invalidContinuation("get_workflow_history")
			}
			after, token = int64(id), position[n:]
		}
		execution := &commonpb.WorkflowExecution{WorkflowId: in.WorkflowID, RunId: runID}
		forward := in.Order != "newest_first"
		pageSize := int32(in.Limit)
		if len(types) > 0 || in.EventRange != nil || in.TimeRange != nil {
			// 0 asks for the server's largest page.
			pageSize = 0
		}
		earlier := func(a, b int64) bool { return forward && a < b || !forward && a > b }
		batch := payloads.Batch(t.Name)
		out := envelope[workflowHistory]{Target: &t.Name, Result: workflowHistory{WorkflowID: in.WorkflowID, RunID: runID, Events: []historyEvent{}}}
		var more bool
	pages:
		for pages := 1; ; pages++ {
			events, next, err := historyPage(ctx, t, svc, execution, forward, pageSize, token)
			if err != nil {
				if pages == 1 && in.Continuation != "" {
					err = continuationError(err, "get_workflow_history")
				}
				return nil, none, err
			}
			for _, e := range events {
				id := e.GetEventId()
				if after != 0 && !earlier(after, id) {
					continue
				}
				at := e.GetEventTime().AsTime()
				if id >= r.First && (r.Last == 0 || id <= r.Last) && (len(types) == 0 || types[e.GetEventType()]) && !at.Before(from) && (tr.Before == "" || !at.After(to)) {
					if len(out.Result.Events) == in.Limit {
						more = true
						break pages
					}
					event, err := toHistoryEvent(e, batch)
					if err != nil {
						return nil, none, err
					}
					out.Result.Events = append(out.Result.Events, event)
					after = id
				}
				if forward && r.Last != 0 && id >= r.Last || !forward && id <= r.First {
					break pages
				}
			}
			if len(next) == 0 {
				break
			}
			token = next
			if len(out.Result.Events) == in.Limit || pages == maxHistoryPages {
				more = true
				break
			}
		}
		if err := batch.Render(ctx); err != nil {
			return nil, none, err
		}
		out.Complete = !more
		if out.Complete {
			return nil, out, nil
		}
		continuation, ok := encodeContinuation(append(binary.AppendUvarint(nil, uint64(after)), token...), "get_workflow_history", binding...)
		if !ok {
			return nil, out, nil
		}
		args := map[string]any{"target": t.Name, "workflow_id": in.WorkflowID, "run_id": runID, "order": in.Order, "limit": in.Limit, "continuation": continuation}
		if in.EventTypes != nil {
			args["event_types"] = in.EventTypes
		}
		if in.EventRange != nil {
			args["event_range"] = in.EventRange
		}
		if in.TimeRange != nil {
			args["time_range"] = in.TimeRange
		}
		out.NextCall = &nextCall{Name: "get_workflow_history", Arguments: args}
		return nil, out, nil
	}
}

// resolveRunID returns w's run ID, or the ID of the workflow's latest run if w gives none.
func resolveRunID(ctx context.Context, t *config.Target, svc workflowservice.WorkflowServiceClient, w workflowRef) (string, error) {
	if w.WorkflowID == "" {
		return "", &toolError{Code: "invalid_argument", Message: "workflow_id is required"}
	}
	if w.RunID != "" {
		return w.RunID, nil
	}
	desc, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		return svc.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: t.Namespace,
			Execution: &commonpb.WorkflowExecution{WorkflowId: w.WorkflowID},
		}, opts...)
	})
	return desc.GetWorkflowExecutionInfo().GetExecution().GetRunId(), err
}

// historyPage returns a page of execution's history, oldest first if forward and newest first if not, of at most
// pageSize events, or the server's largest page if pageSize is 0, and the token of the next page.
func historyPage(ctx context.Context, t *config.Target, svc workflowservice.WorkflowServiceClient, execution *commonpb.WorkflowExecution, forward bool, pageSize int32, token []byte) ([]*historypb.HistoryEvent, []byte, error) {
	if forward {
		resp, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.GetWorkflowExecutionHistoryResponse, error) {
			return svc.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: t.Namespace, Execution: execution, MaximumPageSize: pageSize, NextPageToken: token}, opts...)
		})
		return resp.GetHistory().GetEvents(), resp.GetNextPageToken(), err
	}
	resp, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.GetWorkflowExecutionHistoryReverseResponse, error) {
		return svc.GetWorkflowExecutionHistoryReverse(ctx, &workflowservice.GetWorkflowExecutionHistoryReverseRequest{Namespace: t.Namespace, Execution: execution, MaximumPageSize: pageSize, NextPageToken: token}, opts...)
	})
	return resp.GetHistory().GetEvents(), resp.GetNextPageToken(), err
}

func eventTypes(names []string) (map[enumspb.EventType]bool, error) {
	types := map[enumspb.EventType]bool{}
	var bad []string
	for _, name := range names {
		if name == "failures" {
			for n := range enumspb.EventType_name {
				if s := enumspb.EventType(n).String(); strings.HasSuffix(s, "Failed") || strings.HasSuffix(s, "TimedOut") {
					types[enumspb.EventType(n)] = true
				}
			}
			continue
		}
		typ, err := enumspb.EventTypeFromString(name)
		if err != nil || typ == enumspb.EVENT_TYPE_UNSPECIFIED {
			bad = append(bad, strconv.Quote(name))
			continue
		}
		types[typ] = true
	}
	if len(bad) > 0 {
		return nil, &toolError{Code: "invalid_argument", Message: fmt.Sprintf("these event_types are neither event types nor categories: %s; give event types as get_workflow_history returns them in event_type, such as ActivityTaskFailed, or the category failures", strings.Join(bad, ", "))}
	}
	return types, nil
}

func toHistoryEvent(e *historypb.HistoryEvent, batch *payload.Batch) (historyEvent, error) {
	event := historyEvent{EventID: e.GetEventId(), EventTime: timeOf(e.GetEventTime()), EventType: e.GetEventType().String(), Attributes: map[string]any{}}
	var err error
	m := e.ProtoReflect()
	if fd := m.WhichOneof(m.Descriptor().Oneofs().ByName("attributes")); fd != nil {
		if event.Attributes, err = protoFields(m.Get(fd).Message(), batch); err != nil {
			return historyEvent{}, err
		}
	}
	if event.Links, err = eventLinks(e, batch); err != nil {
		return historyEvent{}, err
	}
	return event, nil
}

func eventLinks(e *historypb.HistoryEvent, batch *payload.Batch) ([]map[string]any, error) {
	links := []map[string]any{}
	for _, l := range e.GetLinks() {
		link, err := protoFields(l.ProtoReflect(), batch)
		if err != nil {
			return nil, err
		}
		links = append(links, link)
	}
	return links, nil
}

// protoFields returns the fields set in m by their proto names, with payloads, failures and search attributes as get_workflows gives them.
func protoFields(m protoreflect.Message, batch *payload.Batch) (map[string]any, error) {
	out := map[string]any{}
	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		out[string(fd.Name())], err = protoField(fd, v, batch)
		return err == nil
	})
	return out, err
}

func protoField(fd protoreflect.FieldDescriptor, v protoreflect.Value, batch *payload.Batch) (any, error) {
	var err error
	switch {
	case fd.IsList():
		out := make([]any, v.List().Len())
		for i := range out {
			if out[i], err = protoValue(fd, v.List().Get(i), batch); err != nil {
				return nil, err
			}
		}
		return out, nil
	case fd.IsMap():
		out := map[string]any{}
		v.Map().Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
			out[k.String()], err = protoValue(fd.MapValue(), v, batch)
			return err == nil
		})
		return out, err
	}
	return protoValue(fd, v, batch)
}

func protoValue(fd protoreflect.FieldDescriptor, v protoreflect.Value, batch *payload.Batch) (any, error) {
	switch fd.Kind() {
	case protoreflect.EnumKind:
		// The registered Go enum type gives the short name that get_workflows uses, such as Failed.
		if typ, err := protoregistry.GlobalTypes.FindEnumByName(fd.Enum().FullName()); err == nil {
			return fmt.Sprint(typ.New(v.Enum())), nil
		}
		return v.Enum(), nil
	case protoreflect.MessageKind:
		switch m := v.Message().Interface().(type) {
		case *commonpb.Payload:
			return batch.Add(m), nil
		case *commonpb.Payloads:
			return batch.AddAll(m), nil
		case *failurepb.Failure:
			return toFailure(m, batch), nil
		case *commonpb.SearchAttributes:
			return searchAttributes(m)
		case payloadFields:
			return payloadMap(m, batch), nil
		case *timestamppb.Timestamp:
			return m.AsTime(), nil
		case *durationpb.Duration:
			return durationString(m), nil
		}
		return protoFields(v.Message(), batch)
	}
	return v.Interface(), nil
}

// durationString returns d in seconds with the fewest digits that give it, such as 1.5s.
func durationString(d *durationpb.Duration) string {
	return strconv.FormatFloat(d.AsDuration().Seconds(), 'f', -1, 64) + "s"
}
