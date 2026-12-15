// Package server exposes the MCP tools as an MCP server, which runs over stdio or, through
// NewMux, over streamable HTTP. With auth configured, NewMux puts the token check in front
// of /mcp and serves the protected resource metadata, and an authorization section limits
// each caller to the tools and targets it gives the caller. With a token exchange config,
// each tool call goes to the Temporal Cloud namespace it names as the caller.
package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/cloud-sdk/api/cloudservice/v1"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/identity"
	"github.com/temporalio/temporal-mcp/internal/payload"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

type envelope[T any] struct {
	Target   *string   `json:"target"`
	Result   T         `json:"result"`
	Complete bool      `json:"complete"`
	NextCall *nextCall `json:"next_call"`
}

type nextCall struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

const maxPageSize = 100

// boundPageSize gives p, a property that caps how many results a call returns, a range of 1 to maxPageSize and a
// default of 25, and appends the range to p's description.
func boundPageSize(p *jsonschema.Schema) {
	p.Minimum, p.Maximum, p.Default = new(1.0), new(float64(maxPageSize)), json.RawMessage("25")
	p.Description += fmt.Sprintf(", from 1 to %d", maxPageSize)
}

// maxJSONInteger, 2^53-1, is the largest integer a JSON number holds exactly, and the maximum of an int64 argument:
// the SDK validates arguments as float64, in which math.MaxInt64 rounds up to 2^63 and overflows an int64.
const maxJSONInteger = 1<<53 - 1

// maxListItems is the most items a list argument, such as get_workflows' workflows, may have, and the most entries a
// cut result list has, such as each list in a get_workflow_history_summary result or get_schedules' running_workflows.
const maxListItems = 50

// boundList limits p, a list property, to 1 to maxListItems items, and key, the schema of each item's key, to a
// nonempty string, and appends the range of items to p's description.
func boundList(p, key *jsonschema.Schema) {
	p.MinItems, p.MaxItems, key.MinLength = new(1), new(maxListItems), new(1)
	p.Description += fmt.Sprintf(", from 1 to %d", maxListItems)
}

var readOnlyAnnotations = &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true}

// A toolServer is an MCP server that knows the access, read or write, and the input schema of each tool addTool adds
// to it, the snapshot that each request starts with, and where its errors are logged.
type toolServer struct {
	*mcp.Server
	access  map[string]string
	inputs  map[string]*jsonschema.Schema
	mu      sync.Mutex
	current *snapshot
	logger  *slog.Logger
}

// schemaFor returns the schema inferred from T with opts, which may be nil, and panics naming tool and which schema, such as "input", if it cannot.
func schemaFor[T any](tool, which string, opts *jsonschema.ForOptions) *jsonschema.Schema {
	schema, err := jsonschema.For[T](opts)
	if err != nil {
		panic(fmt.Errorf("tool %q: %s schema: %w", tool, which, err))
	}
	return schema
}

func addTool[In, Out any](s *toolServer, def *mcp.Tool, rpcs []string, h mcp.ToolHandlerFor[In, Out]) string {
	if def.InputSchema == nil {
		def.InputSchema = schemaFor[In](def.Name, "input", nil)
	}
	if def.OutputSchema == nil {
		def.OutputSchema = schemaFor[Out](def.Name, "output", nil)
	}
	s.inputs[def.Name], _ = def.InputSchema.(*jsonschema.Schema)
	s.access[def.Name] = "write"
	if def.Annotations != nil && def.Annotations.ReadOnlyHint {
		s.access[def.Name] = "read"
	}
	// The handler encodes the output itself: the SDK would re-encode it through float64, corrupting integers above 2^53.
	mcp.AddTool(s.Server, def, func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, any, error) {
		ctx = temporal.WithTool(ctx, def.Name, rpcs, toolTargets(ctx))
		if req.Extra != nil {
			ctx = payload.WithRequestHeader(ctx, req.Extra.Header)
			if req.Extra.TokenInfo != nil {
				caller := identity.CallerFromTokenInfo(req.Extra.TokenInfo)
				caller.AccessToken = identity.BearerToken(req.Extra.Header)
				ctx = identity.WithCaller(ctx, caller)
			}
		}
		_, out, err := h(ctx, req, in)
		if err != nil {
			return nil, nil, err
		}
		b, err := json.Marshal(out)
		if err != nil {
			return nil, nil, err
		}
		return &mcp.CallToolResult{StructuredContent: json.RawMessage(b), Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}}, nil, nil
	})
	return def.Name
}

// addTools registers the server's tools on s and returns their names.
func addTools(s *toolServer) []string {
	return []string{addTool(s, &mcp.Tool{
		Name:        "list_available_targets",
		Description: "List the Temporal targets you can use, and how tool responses show each one's payloads. complete is false when this server could not find them all, and error says why.",
		Annotations: readOnlyAnnotations,
	}, listAvailableTargetsRPCs, pinned(func(sn *snapshot) mcp.ToolHandlerFor[struct{}, envelope[targetList]] {
		return listAvailableTargets(sn, s.logger)
	})), addTool(s, &mcp.Tool{
		Name:        "check_connection",
		Description: "Check that this server can reach a target's Temporal server and namespace, and its codec server if it has one.",
		Annotations: readOnlyAnnotations,
	}, []string{
		workflowservice.WorkflowService_GetSystemInfo_FullMethodName,
		workflowservice.WorkflowService_DescribeNamespace_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[checkConnectionInput, envelope[connectionCheck]] {
		return checkConnection(sn.cfg, sn.clients, sn.payloads, sn.source)
	})), addTool(s, &mcp.Tool{
		Name:         "get_workflows",
		Description:  fmt.Sprintf("Get the current state of up to %d workflow runs: for each item of workflows, the run its run_id names, or the workflow's latest run if run_id is omitted. For a closed run, also its result if it completed, or the failure its close event records; a timed-out run has no failure, only status TimedOut. result has an entry for each item of workflows, in the order given. An item that the Temporal server reports not found or invalid, such as an unknown workflow or a malformed run_id, gets an error in its entry and no run, while the other entries are unaffected. Any other error reading an item fails the whole call, and its message starts with the item's path, such as workflows[3].", maxListItems),
		Annotations:  readOnlyAnnotations,
		InputSchema:  getWorkflowsInputSchema(),
		OutputSchema: getWorkflowsOutputSchema(),
	}, []string{
		workflowservice.WorkflowService_DescribeWorkflowExecution_FullMethodName,
		workflowservice.WorkflowService_GetWorkflowExecutionHistory_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[getWorkflowsInput, envelope[[]workflowEntry]] {
		return getWorkflows(sn.cfg, sn.clients, sn.payloads)
	})), addTool(s, &mcp.Tool{
		Name:        "get_workflow_history",
		Description: "Get the events of a workflow run's history, oldest first unless order is newest_first, each with its event_id, event_time, event_type, attributes and links; run_id in the result is the run read. links point to related executions, such as the workflow run a Nexus operation started; read a linked run in another namespace with get_workflows on the target for that namespace (see list_available_targets). event_types (event types, or the category failures: every event type that ends in Failed or TimedOut), time_range (RFC 3339 timestamps, as in event_time) and event_range filter the events, and combine; each range includes its bounds. A call can return fewer than limit events, even none, while more events still match: until complete is true, call next_call's tool with its arguments unchanged for the rest.",
		Annotations: readOnlyAnnotations,
		InputSchema: getWorkflowHistoryInputSchema(),
	}, []string{
		workflowservice.WorkflowService_DescribeWorkflowExecution_FullMethodName,
		workflowservice.WorkflowService_GetWorkflowExecutionHistory_FullMethodName,
		workflowservice.WorkflowService_GetWorkflowExecutionHistoryReverse_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[getWorkflowHistoryInput, envelope[workflowHistory]] {
		return getWorkflowHistory(sn.cfg, sn.clients, sn.payloads)
	})), addTool(s, &mcp.Tool{
		Name:        "get_workflow_history_summary",
		Description: fmt.Sprintf("Summarize a workflow run's whole history, which this server reads in full: for each activity type, marker name, child workflow type, Nexus operation, signal name received or sent and update name, and for timers and workflow tasks, exact counts of their events by outcome, where open counts those scheduled or initiated that have no closing event. Event IDs to read with get_workflow_history are on activity types (first and last), marker names and received signal names (last), and each last_failure, unsuccessful entry and open timer. An activity type's max_attempt is the highest attempt that an ActivityTaskStarted event records, and last_failure can be an earlier attempt's failure that such an event records. Temporal writes that event only when the activity closes, and nothing about an open activity's retries, so an activity still retrying counts in open but not in max_attempt or last_failure (get_workflows has its attempt and last failure). Local activities appear in markers, without their activity types, named LocalActivity by the Go and Java SDKs and core_local_activity by the Python, TypeScript, .NET and Ruby SDKs, and one retried after a backoff timer records more than one marker. After a workflow task fails, its retries write no events until one completes, so workflow_tasks.failed counts a streak of failures once. unsuccessful lists the child workflows and Nexus operations that failed to start or ended without completing, the updates that failed, and the markers that recorded a failure, where a local activity's entry can be a failure it then retried after a backoff timer, so the local activity may still have completed. Each last_failure, and each update and marker in unsuccessful, has the failure's message and message_unavailable, which is null unless the SDK encoded the message and this server cannot show it, and then says why, payload_handling or decode_failed, while message is what was stored unencoded, often Encoded failure. timers.open lists, while the run is open, the timers that neither fired nor were canceled. close is the run's close event, null if the run was open when read, and coverage says which events were read. run_id in the result is the run read: the workflow's latest run if run_id is omitted. The summary has no payloads, such as inputs, results or failure details, and leaves the run's current state to get_workflows. Each list has up to %d entries, lists of counts most frequent first and the others newest first; a cut list gives in omitted how many entries it left out, and in next_call a get_workflow_history call whose events include all of them, and complete is false when any list is cut.", maxListItems),
		Annotations: readOnlyAnnotations,
	}, []string{
		workflowservice.WorkflowService_DescribeWorkflowExecution_FullMethodName,
		workflowservice.WorkflowService_GetWorkflowExecutionHistoryReverse_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[getWorkflowHistorySummaryInput, envelope[historySummary]] {
		return getWorkflowHistorySummary(sn.cfg, sn.clients, sn.payloads)
	})), addTool(s, &mcp.Tool{
		Name:        "query_workflow",
		Description: "Run the query handler query_type on a workflow run, the run its run_id names or the workflow's latest run if run_id is omitted, and return what the handler returns. input, an array of JSON values, gives the query's arguments in order. Any query handler the workflow defines can be queried, and the SDKs build in two: __stack_trace, where the workflow's code is blocked right now, and __temporal_workflow_metadata, the workflow's query, signal and update handlers with their descriptions. A query whose handler fails, or that the worker rejects, such as for an unknown query_type or arguments the handler does not accept, returns error invalid_argument with the worker's message. A worker must be running to answer, so error timeout usually means no worker polls the workflow's task queue, which get_task_queues shows. Error failed_precondition means the Temporal server did not pass the query to a worker, and its message says why, such as that no worker polled the task queue recently, the workflow task keeps failing or the run is paused.",
		Annotations: readOnlyAnnotations,
	}, []string{
		workflowservice.WorkflowService_QueryWorkflow_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[queryWorkflowInput, envelope[[]*payload.Field]] {
		return queryWorkflow(sn.cfg, sn.clients, sn.payloads)
	})), addTool(s, &mcp.Tool{
		Name:         "get_task_queues",
		Description:  fmt.Sprintf("Get the pollers and backlog of up to %d task queues, with a section in each for every task queue type asked for: up to %d of the type's pollers, most recently polled first, and poller_count, the number of pollers (complete is false when any section's list of pollers is cut); the approximate backlog count and the age of its oldest task; and the tasks added and dispatched per second, averaged over about the last 30 seconds. These stats are null if the Temporal server does not report them. A task queue that no worker polls and no task was added to gets sections with no pollers and no backlog, not an error. result has an entry for each name in task_queues, in the order given. A name that the Temporal server rejects as invalid, such as one that is too long, gets an error in its entry and no sections, while the other entries are unaffected. Any other error reading a task queue fails the whole call, and its message starts with the task queue's path, such as task_queues[3].", maxListItems, maxPollers),
		Annotations:  readOnlyAnnotations,
		InputSchema:  getTaskQueuesInputSchema(),
		OutputSchema: getTaskQueuesOutputSchema(),
	}, []string{
		workflowservice.WorkflowService_DescribeTaskQueue_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[getTaskQueuesInput, envelope[[]taskQueue]] {
		return getTaskQueues(sn.cfg, sn.clients)
	})), addTool(s, &mcp.Tool{
		Name:        "search_workflows",
		Description: "Search a target's workflow runs with a Visibility query (every run without one) and return a page of them. Each run has workflow_id, run_id and the search attributes asked for in fields, which uses the same names as query (see list_search_attributes); one the run lacks is null (HistoryLength, HistorySizeBytes, StateTransitionCount and ExecutionDuration are null until the run closes). For the next page, call next_call's tool with its arguments unchanged.",
		Annotations: readOnlyAnnotations,
		InputSchema: searchWorkflowsInputSchema(),
	}, []string{
		workflowservice.WorkflowService_ListWorkflowExecutions_FullMethodName,
		operatorservice.OperatorService_ListSearchAttributes_FullMethodName,
		cloudservice.CloudService_GetNamespace_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[searchWorkflowsInput, envelope[workflowSearch]] {
		return searchWorkflows(sn.cfg, sn.clients, sn.names)
	})), addTool(s, &mcp.Tool{
		Name:        "count_workflows",
		Description: "Count a target's workflow runs that match a Visibility query (every run without one), and with group_by, how many have each value of that search attribute. Counts are approximate.",
		Annotations: readOnlyAnnotations,
	}, []string{
		workflowservice.WorkflowService_CountWorkflowExecutions_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[countWorkflowsInput, envelope[workflowCount]] {
		return countWorkflows(sn.cfg, sn.clients)
	})), addTool(s, &mcp.Tool{
		Name:        "list_search_attributes",
		Description: "List the search attributes that a target's Visibility queries can use, with their types. complete is false when the target's custom search attributes cannot be listed.",
		Annotations: readOnlyAnnotations,
	}, []string{
		operatorservice.OperatorService_ListSearchAttributes_FullMethodName,
		cloudservice.CloudService_GetNamespace_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[listSearchAttributesInput, envelope[searchAttributeList]] {
		return listSearchAttributes(sn.cfg, sn.clients, sn.names)
	})), addTool(s, &mcp.Tool{
		Name:        "search_schedules",
		Description: fmt.Sprintf("Search a target's schedules with a Visibility query (every schedule without one) and return a page of them, at most page_size and never more than %d. Each has schedule_id, the workflow_type of the runs it starts, whether it is paused, its notes, next_action_time, the next time its spec gives (null if none), and, over its latest starts that the Temporal server keeps for this list (up to 5): latest_action, the latest of them, with start_workflow_result, the run it started, which get_workflows takes as an item of workflows, and start_workflow_status, the status of the workflow's latest run, which is a later run than the one started if the workflow retried or continued as new (get_workflows reads the latest run when given only its workflow_id); recent_action_counts, how many of them have each start_workflow_status; and oldest_action_time, when the oldest of them started (null, like latest_action, if there are none). get_schedules has the rest. For the next page, call next_call's tool with its arguments unchanged.", maxPageSize),
		Annotations: readOnlyAnnotations,
		InputSchema: searchSchedulesInputSchema(),
	}, []string{
		workflowservice.WorkflowService_ListSchedules_FullMethodName,
		workflowservice.WorkflowService_ListWorkflowExecutions_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[searchSchedulesInput, envelope[scheduleSearch]] {
		return searchSchedules(sn.cfg, sn.clients)
	})), addTool(s, &mcp.Tool{
		Name:         "get_schedules",
		Description:  fmt.Sprintf("Get up to %d schedules, each with spec, when it starts runs; action, the workflow it starts (each start appends a timestamp to workflow_id; Temporal servers so far ignore policies.keep_original_workflow_id); policies; state, such as whether it is paused and its notes; and info, what it has done and will do. spec gives cron strings and calendars as structured_calendar entries, each matching the times whose every field is in one of that field's ranges, where an empty year list matches every year and an empty list in any other field matches nothing. info counts the runs the schedule started (action_count) and the starts it skipped because they missed the catchup window (missed_catchup_window), because of its overlap policy (overlap_skipped) or because its buffer was full (buffer_dropped). running_workflows lists, newest first, up to %d of the runs that Visibility shows running with TemporalScheduledById set to the schedule's ID, which a workflow keeps when it retries or continues as new, so each is the current run of a workflow the schedule started. complete is false when any schedule's running_workflows lists fewer than all of them. recent_actions lists its latest starts, oldest first, each with start_workflow_result, the run it started, which get_workflows takes as an item of workflows, and start_workflow_status, the status of that workflow's latest run, which is a later run than the one started if the workflow retried or continued as new (get_workflows reads the latest run when given only its workflow_id). future_action_times lists the next times its spec gives, no more than remaining_actions of them when limited_actions is true. result has an entry for each ID in schedule_ids, in the order given. An ID that the Temporal server reports not found or invalid gets an error in its entry and no schedule, while the other entries are unaffected. Any other error reading a schedule fails the whole call, and its message starts with the schedule's path, such as schedule_ids[3].", maxListItems, maxListItems),
		Annotations:  readOnlyAnnotations,
		InputSchema:  getSchedulesInputSchema(),
		OutputSchema: getSchedulesOutputSchema(),
	}, []string{
		workflowservice.WorkflowService_DescribeSchedule_FullMethodName,
		workflowservice.WorkflowService_ListWorkflowExecutions_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[getSchedulesInput, envelope[[]scheduleEntry]] {
		return getSchedules(sn.cfg, sn.clients, sn.payloads)
	})), addTool(s, &mcp.Tool{
		Name:        "list_startable_workflows",
		Description: "List the workflows you can start on a target with start_workflow: each one's type, the task queue its runs start on, and, if whoever runs this server gives them, a description and input_schema, a JSON Schema for each of the workflow's arguments in order. This server does not check start_workflow's input against input_schema.",
		Annotations: readOnlyAnnotations,
	}, []string{
		workflowservice.WorkflowService_DescribeNamespace_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[listStartableWorkflowsInput, envelope[startableWorkflowList]] {
		return listStartableWorkflows(sn.cfg, sn.clients, sn.source)
	})), addTool(s, &mcp.Tool{
		Name:        "start_workflow",
		Description: "Start a run of workflow_type under workflow_id, with input, an array of JSON values, as the workflow's arguments in order. workflow_type must be one that list_startable_workflows lists for the target, and the run starts on the task queue listed with it; any other workflow type starts no run and returns error not_found. If a run of workflow_id is running, workflow_id_conflict_policy decides what happens: fail, the default, starts no run and returns error already_started, whose message gives the running run's run_id; use_existing starts no run and returns the running run, with started false. If workflow_id's latest run has closed, workflow_id_reuse_policy decides whether a new run may start: allow_duplicate, the default, always; allow_duplicate_failed_only, only if that run failed, timed out, was canceled or was terminated; reject_duplicate, never. When it may not, no run starts and the call returns error already_started with the closed run's run_id. The run makes no progress until a worker polls its task queue. If a call fails with error timeout, temporal_unavailable or server_shutting_down, the run may have started: check workflow_id with get_workflows before calling again.",
		InputSchema: startWorkflowInputSchema(),
	}, []string{
		workflowservice.WorkflowService_DescribeNamespace_FullMethodName,
		workflowservice.WorkflowService_StartWorkflowExecution_FullMethodName,
	}, pinned(func(sn *snapshot) mcp.ToolHandlerFor[startWorkflowInput, envelope[startWorkflowResult]] {
		return startWorkflow(sn.cfg, sn.clients, sn.payloads, sn.source)
	}))}
}

// A Server is an MCP server whose config Reload can replace while it serves.
type Server struct {
	*toolServer
	tools []string
}

// NewServer returns the MCP server for the given configuration, making
// Temporal calls through clients and rendering the payloads in tool responses
// with payloads. Without authorization, tools that write require cfg.AllowWrites;
// with it, each caller may use only what cfg's authorization gives it.
// records gets an audit record of each tool call, as a line of JSON; a call
// whose record cannot be written fails. logger gets the cause of each internal
// error.
// Cancelling subscriptions ends subscription listeners without cancelling tool calls.
// Once ctx is done, the server cancels each request in progress and each
// request it gets, whatever its MCP protocol version, so tool calls end with
// outcome cancelled.
// It fails if cfg, unless a token exchange config, has an auth section but no authorization, if an
// authorization profile names a tool the server does not have or
// list_startable_workflows, if a profile's ToolsDeny leaves it no tools, if a
// profile has Workflows without start_workflow or start_workflow without
// Workflows. It logs a warning for each profile whose AllowWrites is ignored.
// It sets the Tools of each authorization profile without them to the server's
// read-only tools other than list_startable_workflows and those in the
// profile's ToolsDeny.
func NewServer(ctx, subscriptions context.Context, name, version string, cfg *config.Config, clients *temporal.Clients, payloads *payload.Renderer, records io.Writer, logger *slog.Logger) (*Server, error) {
	ts, tools := newServer(ctx, subscriptions, name, version, cfg, clients, payloads, records, logger)
	s := &Server{toolServer: ts, tools: tools}
	if err := s.resolveAuthorization(cfg); err != nil {
		return nil, err
	}
	return s, nil
}

// Reload makes the requests that start from now on use cfg, clients and
// payloads instead, after checking cfg and setting its profiles' Tools as
// NewServer does, and closes the clients the server used before once the tool
// calls that started with them end. If cfg fails those checks, Reload closes
// clients and the server keeps what it had. cfg must have the auth section of
// the config that NewMux serves s with.
func (s *Server) Reload(cfg *config.Config, clients *temporal.Clients, payloads *payload.Renderer) error {
	if err := s.resolveAuthorization(cfg); err != nil {
		clients.Close()
		return err
	}
	s.replace(newSnapshot(cfg, clients, payloads))
	return nil
}

// resolveAuthorization checks cfg's authorization and sets its profiles' Tools as NewServer describes.
func (s *Server) resolveAuthorization(cfg *config.Config) error {
	if cfg.Auth != nil && cfg.TokenExchange == nil && cfg.Authorization == nil {
		return errors.New("authorization: required with an auth section")
	}
	return resolveProfileTools(cfg, s.tools, s.access, s.logger)
}

// NewMux returns an HTTP handler that serves s, the Server field of a
// [NewServer] server for cfg, over the MCP streamable HTTP transport at /mcp.
// With auth configured, /mcp requires a valid access token, logger gets the
// reason for each rejected token or verification failure, and the protected
// resource metadata is served at the path the token challenge points to. GET
// /healthz gets 200 ok, without a token.
func NewMux(s *mcp.Server, cfg *config.Config, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") })
	handler := newHandler(s, cfg)
	if cfg.Auth != nil {
		metadataPath, metadata := identity.MetadataPath(cfg.Auth.Resource), identity.MetadataHandler(cfg.Auth)
		// The TypeScript SDK drops the trailing slash when it builds the metadata path itself, so that path is served too.
		trimmedPath := strings.TrimSuffix(metadataPath, "/")
		// Matched exactly rather than as a ServeMux pattern, which would read wildcards or a method in the configured path.
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != metadataPath && r.URL.Path != trimmedPath {
				http.NotFound(w, r)
				return
			}
			metadata.ServeHTTP(w, r)
		})
		handler = identity.RequireToken(cfg.Auth, cfg.TokenExchange != nil, logger, handler)
	}
	mux.Handle("/mcp", handler)
	return mux
}

// newHandler serves s statelessly: go-sdk serves MCP 2026-07-28 only on a stateless handler.
func newHandler(s *mcp.Server, cfg *config.Config) http.Handler {
	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s }, &mcp.StreamableHTTPOptions{Stateless: true, PropagateRequestCancellation: true, DisableLocalhostProtection: cfg.Auth != nil})
}

// newServer returns the MCP server, which cancels its requests once ctx is done, and the names of its tools.
func newServer(ctx, subscriptions context.Context, name, version string, cfg *config.Config, clients *temporal.Clients, payloads *payload.Renderer, records io.Writer, logger *slog.Logger) (*toolServer, []string) {
	s := &toolServer{Server: mcp.NewServer(&mcp.Implementation{Name: name, Version: version}, nil), access: map[string]string{}, inputs: map[string]*jsonschema.Schema{}, current: newSnapshot(cfg, clients, payloads), logger: logger}
	s.AddReceivingMiddleware(recoverPanics(logger), cancelWith(ctx, subscriptions), pin(s), audit(records, logger, s.access), normalizeToolCalls(s.inputs), authorize(s.access))
	return s, addTools(s)
}

type targetList struct {
	Targets []targetInfo `json:"targets"`
	Error   *toolError   `json:"error" jsonschema:"with complete false, why this server could not find all the targets you can use"`
}

type targetInfo struct {
	Name            string   `json:"name"`
	Aliases         []string `json:"aliases"`
	Namespace       string   `json:"namespace"`
	Description     string   `json:"description"`
	PayloadHandling string   `json:"payload_handling" jsonschema:"how tool responses show this target's payloads, such as workflow inputs and results: omit leaves their contents out; passthrough shows them as Temporal stores them, which may be encrypted or compressed; decode shows them as the target's codec server decodes them. Whoever runs this server sets it for each target"`
}

func listAvailableTargets(sn *snapshot, logger *slog.Logger) mcp.ToolHandlerFor[struct{}, envelope[targetList]] {
	return func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, envelope[targetList], error) {
		targets, listErr, err := sn.source.list(ctx, sn, logger)
		if err != nil {
			return nil, envelope[targetList]{}, err
		}
		list := targetList{Targets: []targetInfo{}, Error: listErr}
		for _, t := range targets {
			aliases := t.Aliases
			if aliases == nil {
				aliases = []string{}
			}
			list.Targets = append(list.Targets, targetInfo{
				Name:            t.Name,
				Aliases:         aliases,
				Namespace:       t.Namespace,
				Description:     t.Description,
				PayloadHandling: cmp.Or(t.PayloadHandling, config.PayloadOmit),
			})
		}
		return nil, envelope[targetList]{Result: list, Complete: list.Error == nil}, nil
	}
}
