package server

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

func TestTemporalError(t *testing.T) {
	tests := []struct {
		code      codes.Code
		want      string
		retryable bool
	}{
		{codes.NotFound, "not_found", false},
		{codes.InvalidArgument, "invalid_argument", false},
		{codes.DeadlineExceeded, "timeout", true},
		{codes.ResourceExhausted, "rate_limited", true},
		{codes.Unavailable, "temporal_unavailable", true},
		{codes.PermissionDenied, "permission_denied", false},
		{codes.FailedPrecondition, "failed_precondition", false},
	}
	for _, tt := range tests {
		t.Run(tt.code.String(), func(t *testing.T) {
			var got *toolError
			if !errors.As(temporalError(status.Error(tt.code, "x"), &config.Target{Address: "a:7233"}, &peer.Peer{}, temporalServer), &got) {
				t.Fatal("not a tool error")
			}
			if got.Code != tt.want || got.Retryable != tt.retryable {
				t.Errorf("code = %s, retryable = %v, want %s, %v", got.Code, got.Retryable, tt.want, tt.retryable)
			}
		})
	}
}

type flakyWorkflowService struct {
	workflowservice.UnimplementedWorkflowServiceServer
	errs       []error
	calls      atomic.Int32
	mu         sync.Mutex
	requestIDs []string
}

// fail returns f.errs[i] for call i, counted from 0, and the last of f.errs for every call after.
func (f *flakyWorkflowService) fail() error {
	return f.errs[min(int(f.calls.Add(1)), len(f.errs))-1]
}

func (f *flakyWorkflowService) CountWorkflowExecutions(context.Context, *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	if err := f.fail(); err != nil {
		return nil, err
	}
	return &workflowservice.CountWorkflowExecutionsResponse{Count: 7}, nil
}

func (f *flakyWorkflowService) StartWorkflowExecution(_ context.Context, req *workflowservice.StartWorkflowExecutionRequest) (*workflowservice.StartWorkflowExecutionResponse, error) {
	f.mu.Lock()
	f.requestIDs = append(f.requestIDs, req.GetRequestId())
	f.mu.Unlock()
	if err := f.fail(); err != nil {
		return nil, err
	}
	return &workflowservice.StartWorkflowExecutionResponse{RunId: "r", Started: true}, nil
}

// throttledFor returns the error of a call that the server throttles, asking for a retry after delay.
func throttledFor(message string, delay time.Duration) error {
	st, _ := status.New(codes.ResourceExhausted, message).WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(delay)})
	return st.Err()
}

func TestCallServerRetries(t *testing.T) {
	unavailable, throttled := status.Error(codes.Unavailable, "x"), status.Error(codes.ResourceExhausted, "x")
	tests := []struct {
		name      string
		errs      []error
		wantCalls int32
		wantError string
	}{
		{"blip", []error{unavailable, nil}, 2, ""},
		{"down", []error{unavailable}, 4, "temporal_unavailable"},
		{"throttled", []error{throttled, throttled, throttled, nil}, 4, ""},
		{"throttled, then unavailable", []error{throttled, unavailable, unavailable, unavailable, nil}, 5, ""},
		{"throttled until the deadline", []error{throttled}, 5, "rate_limited"},
		{"throttled with a delay inside the deadline", []error{throttledFor("x", 3*time.Second)}, 2, "rate_limited"},
		{"throttled with a delay past the deadline", []error{throttledFor("x", time.Minute)}, 1, "rate_limited"},
		{"message too large", []error{status.Error(codes.ResourceExhausted, "grpc: received message larger than max (5 vs. 4)")}, 1, "rate_limited"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &flakyWorkflowService{errs: tt.errs}
			ln := listen(t)
			serve(t, ln, fake)
			cfg := &config.Config{Targets: []config.Target{{Name: "a", Description: "x", Address: ln.Addr().String(), Namespace: "default"}}}
			clients, err := temporal.NewClients(cfg, "http", "test", "0", slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx = temporal.WithTool(context.WithValue(ctx, targetsKey{}, []string{"a"}), "count_workflows", []string{workflowservice.WorkflowService_CountWorkflowExecutions_FullMethodName}, []string{"a"})

			_, env, err := countWorkflows(cfg, clients)(ctx, nil, countWorkflowsInput{Target: "a"})

			var te *toolError
			switch {
			case tt.wantError == "" && (err != nil || env.Result.Count != 7):
				t.Errorf("count = %d, error = %v; want 7 and no error", env.Result.Count, err)
			case tt.wantError != "" && (!errors.As(err, &te) || te.Code != tt.wantError):
				t.Errorf("error = %v, want %s", err, tt.wantError)
			}
			if got := fake.calls.Load(); got != tt.wantCalls {
				t.Errorf("calls = %d, want %d", got, tt.wantCalls)
			}
			if ctx.Err() != nil {
				t.Error("the call returned at its deadline, want it to return once no retry fits before the deadline")
			}
		})
	}
}

func TestCallServerGivesUpItsSeatWhileWaitingToRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var releases []func()
		for range maxConcurrentCalls - 1 {
			release, _ := serverSeats.take(t.Context())
			releases = append(releases, release)
		}
		var calls atomic.Int32
		failed := make(chan error)
		go func() {
			_, err := callServer(t.Context(), &config.Target{}, temporalServer, func(context.Context, ...grpc.CallOption) (struct{}, error) {
				calls.Add(1)
				return struct{}{}, status.Error(codes.ResourceExhausted, "x")
			})
			failed <- err
		}()
		synctest.Wait()

		start := time.Now()
		release, _ := serverSeats.take(t.Context())
		if waited := time.Since(start); waited != 0 {
			t.Errorf("another call waited %v for a seat while a throttled call waited to retry, want a seat at once", waited)
		}
		var te *toolError
		if err := <-failed; !errors.As(err, &te) || te.Code != "rate_limited" || calls.Load() != 1 {
			t.Errorf("the throttled call, which got no seat back before its deadline, made %d calls and returned %v; want 1 call and rate_limited", calls.Load(), err)
		}
		for _, release := range append(releases, release) {
			release()
		}
	})
}

func TestStartWorkflowRetriesWithOneRequestID(t *testing.T) {
	fake := &flakyWorkflowService{errs: []error{status.Error(codes.Unavailable, "x"), nil}}
	ln := listen(t)
	serve(t, ln, fake)
	cfg := &config.Config{Targets: []config.Target{{Name: "a", Description: "x", Address: ln.Addr().String(), Namespace: "default", Workflows: []config.Workflow{{Type: "T", TaskQueue: "q"}}}}}
	clients, err := temporal.NewClients(cfg, "http", "test", "0", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx := temporal.WithTool(context.WithValue(t.Context(), targetsKey{}, []string{"a"}), "start_workflow", []string{workflowservice.WorkflowService_StartWorkflowExecution_FullMethodName}, []string{"a"})

	_, env, err := startWorkflow(cfg, clients, newRenderer(t, cfg, slog.New(slog.DiscardHandler)), configTargets{})(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{}}, startWorkflowInput{Target: "a", WorkflowID: "w", WorkflowType: "T"})

	if err != nil || !env.Result.Started {
		t.Fatalf("result = %+v, error = %v; want a started run", env.Result, err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if ids := fake.requestIDs; len(ids) != 2 || ids[0] == "" || ids[0] != ids[1] {
		t.Errorf("request IDs = %q, want one request ID on both attempts", ids)
	}
}
