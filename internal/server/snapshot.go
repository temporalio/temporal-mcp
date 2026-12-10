// Snapshots: what the server builds from one config. Each tool call keeps the snapshot it
// starts with until it ends, while Reload replaces the snapshot for the requests after it.

package server

import (
	"context"
	"log/slog"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/payload"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

// A snapshot is a config with the clients and payload renderer for its targets, the source in which its tool calls
// find their targets, the names of its targets, and the search attribute names that its tool calls listed.
type snapshot struct {
	cfg      *config.Config
	clients  *temporal.Clients
	payloads *payload.Renderer
	source   targetSource
	targets  []string
	names    *searchAttributeNames
	// holders counts the tool calls that hold the snapshot.
	holders sync.WaitGroup
}

// A targetSource is where a snapshot's tool calls find their targets: configTargets finds them among the targets of a
// config with targets, and cloudNamespaces, for a token exchange config, among the Temporal Cloud namespaces.
type targetSource interface {
	// name returns the name of the target that a tool call's target argument arg names under cfg, or false if it
	// names none.
	name(cfg *config.Config, arg string) (string, bool)
	// view returns the snapshot that the tool call req uses in place of sn, or else the error that fails the call.
	view(ctx context.Context, sn *snapshot, req *mcp.CallToolRequest) (*snapshot, error)
	// list returns the targets that list_available_targets lists for the tool call in ctx and, if it could not find
	// them all, the tool error that says why. Its error fails the call.
	list(ctx context.Context, sn *snapshot, logger *slog.Logger) ([]config.Target, *toolError, error)
	// checkRead returns nil if a tool call may read t, and so use its workflows and codec from config, or else the
	// error of the DescribeNamespace call on t that checks it.
	checkRead(ctx context.Context, clients *temporal.Clients, t *config.Target) error
	// checksRead reports whether checkRead calls DescribeNamespace.
	checksRead() bool
}

func newSnapshot(cfg *config.Config, clients *temporal.Clients, payloads *payload.Renderer) *snapshot {
	var source targetSource = configTargets{}
	if cfg.TokenExchange != nil {
		source = cloudNamespaces{}
	}
	sn := &snapshot{cfg: cfg, clients: clients, payloads: payloads, source: source, targets: make([]string, len(cfg.Targets)), names: &searchAttributeNames{}}
	for i, t := range cfg.Targets {
		sn.targets[i] = t.Name
	}
	return sn
}

// narrowed returns sn as one tool call sees it, with targets as its targets and clients as its clients.
func (sn *snapshot) narrowed(targets []config.Target, clients *temporal.Clients) *snapshot {
	cfg := *sn.cfg
	cfg.Targets = targets
	v := &snapshot{cfg: &cfg, clients: clients, payloads: sn.payloads, source: sn.source, names: sn.names}
	for _, t := range targets {
		v.targets = append(v.targets, t.Name)
	}
	return v
}

type snapshotKey struct{}

// snapshotFrom returns the snapshot of the tools/call or tools/list request in ctx.
func snapshotFrom(ctx context.Context) *snapshot {
	sn, _ := ctx.Value(snapshotKey{}).(*snapshot)
	return sn
}

// replace makes next the current snapshot and closes the clients of the one it replaces once the tool calls holding
// it end.
func (s *toolServer) replace(next *snapshot) {
	s.mu.Lock()
	prev := s.current
	s.current = next
	s.mu.Unlock()
	go func() {
		prev.holders.Wait()
		prev.clients.Close()
	}()
}

// pin gives each tools/call request the current snapshot, which it holds until it ends, and each tools/list request
// the current snapshot.
func pin(s *toolServer) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch req.(type) {
			case *mcp.CallToolRequest:
				s.mu.Lock()
				sn := s.current
				sn.holders.Add(1)
				s.mu.Unlock()
				defer sn.holders.Done()
				ctx = context.WithValue(ctx, snapshotKey{}, sn)
			case *mcp.ListToolsRequest:
				s.mu.Lock()
				ctx = context.WithValue(ctx, snapshotKey{}, s.current)
				s.mu.Unlock()
			}
			return next(ctx, method, req)
		}
	}
}

// pinned returns a handler that calls the handler h returns for the snapshot of each call.
func pinned[In, Out any](h func(*snapshot) mcp.ToolHandlerFor[In, Out]) mcp.ToolHandlerFor[In, Out] {
	return func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, Out, error) {
		return h(snapshotFrom(ctx))(ctx, req, in)
	}
}
