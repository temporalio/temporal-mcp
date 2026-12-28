package server

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/cloud-sdk/api/cloudservice/v1"
	resourcepb "go.temporal.io/cloud-sdk/api/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

// maxConcurrentDescribes is the most DescribeNamespace calls that list_available_targets makes at once. Tests change
// it.
var maxConcurrentDescribes = 16

var listAvailableTargetsRPCs = []string{cloudservice.CloudService_GetNamespaces_FullMethodName, workflowservice.WorkflowService_DescribeNamespace_FullMethodName}

// namespaceAddress returns the address of the endpoint of the Temporal Cloud namespace with the given ID. Tests
// replace it.
var namespaceAddress = func(id string) string { return id + ".tmprl.cloud:7233" }

// cloudNamespaces finds a tool call's targets among the Temporal Cloud namespaces, with the settings that a token
// exchange config gives them. A tool call goes to the namespace it names with the caller's own Temporal token, or with
// --stdio the token of the user the server signs in as, and Temporal Cloud decides whether the caller may use it.
type cloudNamespaces struct{}

// name returns arg if it is a namespace ID, and otherwise the name of the namespace that has the alias arg in cfg.
func (cloudNamespaces) name(cfg *config.Config, arg string) (string, bool) {
	if config.NamespaceID.MatchString(arg) {
		return arg, true
	}
	return configTargets{}.name(cfg, arg)
}

// view returns sn narrowed for the tool call req: its one target is the namespace that name finds for req's target
// argument, and has a client. It returns sn if req has no target argument, and sn narrowed to no targets if the
// argument names no namespace. With --stdio, it first waits for the server to sign in, if it has no login, since a
// sign-in outlasts the timeout of a Temporal call.
func (c cloudNamespaces) view(ctx context.Context, sn *snapshot, req *mcp.CallToolRequest) (*snapshot, error) {
	if err := sn.clients.SignIn(ctx); err != nil {
		return nil, temporalError(err, &config.Target{}, &peer.Peer{}, cloudOpsAPI)
	}
	arg := targetArgument(req)
	if arg == nil {
		return sn, nil
	}
	id, ok := c.name(sn.cfg, *arg)
	if !ok {
		return sn.narrowed(nil, sn.clients), nil
	}
	t := namespaceTarget(sn.cfg, id)
	clients, err := sn.clients.Namespace(ctx, t)
	if err != nil {
		return nil, temporalError(err, &t, &peer.Peer{}, temporalServer)
	}
	return sn.narrowed([]config.Target{t}, clients), nil
}

// namespaceTarget returns cfg's target for the namespace with the given ID or, if cfg has none, a target with no
// settings, at the target's address or else the namespace's own endpoint, with that endpoint's host as the name to ask
// for in the TLS handshake.
func namespaceTarget(cfg *config.Config, id string) config.Target {
	t := config.Target{Name: id, Namespace: id}
	if i := slices.IndexFunc(cfg.Targets, func(t config.Target) bool { return t.Name == id }); i >= 0 {
		t = cfg.Targets[i]
	}
	t.Address, t.TLSServerName = cmp.Or(t.Address, namespaceAddress(id)), id+".tmprl.cloud"
	return t
}

// list returns the namespaces that listNamespaces returns, less those whose DescribeNamespace call fails. It logs each
// failure other than a denial, and returns the first as a toolError that names its namespace. Its error, with which it
// logs nothing, is that of GetNamespaces, ctx's if ctx is done once the DescribeNamespace calls return, or else that of
// a DescribeNamespace call that got no Temporal token, as temporal.UserTokenFailed describes. That failure is the
// caller's and not the namespace's, so it also stops the other calls.
func (c cloudNamespaces) list(ctx context.Context, sn *snapshot, logger *slog.Logger) ([]config.Target, *toolError, error) {
	listed, err := listNamespaces(ctx, sn)
	if err != nil {
		return nil, nil, err
	}
	names := make([]string, len(listed))
	for i, t := range listed {
		names[i] = t.Name
	}
	ctx = temporal.WithTool(ctx, "list_available_targets", listAvailableTargetsRPCs, names)
	describes, stop := context.WithCancel(ctx)
	defer stop()
	errs := make([]error, len(listed))
	var wg sync.WaitGroup
	seats := make(chan struct{}, maxConcurrentDescribes)
	for i := range listed {
		wg.Go(func() {
			select {
			case seats <- struct{}{}:
				defer func() { <-seats }()
			case <-describes.Done():
			}
			// Once the listing or the describes stop, a probe gets no client, whether or not it got a seat.
			if errs[i] = describes.Err(); errs[i] != nil {
				return
			}
			// A client that sn.clients doesn't keep closes once its describe returns, not once the listing does.
			ctx, cancel := context.WithCancel(describes)
			defer cancel()
			// The middleware recovers panics only on the handler's own goroutine.
			defer func() {
				if r := recover(); r != nil {
					errs[i] = panicError(r)
				}
			}()
			t := &listed[i]
			clients, err := sn.clients.Namespace(ctx, *t)
			if err != nil {
				errs[i] = temporalError(err, t, &peer.Peer{}, temporalServer)
				return
			}
			if errs[i] = c.checkRead(ctx, clients, t); userTokenFailed(errs[i]) {
				stop()
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if i := slices.IndexFunc(errs, userTokenFailed); i >= 0 {
		return nil, nil, errs[i]
	}
	var readable []config.Target
	var first *toolError
	for i, t := range listed {
		te := &toolError{Code: "internal", Message: "internal error", cause: errs[i]}
		errors.As(errs[i], &te)
		switch {
		case errs[i] == nil:
			readable = append(readable, t)
		case te.Code == "permission_denied":
		default:
			logger.ErrorContext(ctx, "cannot describe namespace", "namespace", t.Namespace, "error", te.cause.Error())
			if first == nil {
				first = &toolError{Code: te.Code, Message: t.Namespace + ": " + te.Message, Retryable: te.Retryable}
			}
		}
	}
	return readable, first, nil
}

// listNamespaces returns the namespaces, on every page of GetNamespaces, that are active or being updated, have a gRPC
// address for API keys and don't allow mTLS, since a namespace that allows both takes no API keys on its own endpoint,
// as the targets that namespaceTarget returns, with their descriptions.
func listNamespaces(ctx context.Context, sn *snapshot) ([]config.Target, error) {
	var targets []config.Target
	req := &cloudservice.GetNamespacesRequest{}
	for {
		resp, err := callServer(ctx, &config.Target{}, cloudOpsAPI, func(ctx context.Context, opts ...grpc.CallOption) (*cloudservice.GetNamespacesResponse, error) {
			return sn.clients.CloudOps("").GetNamespaces(ctx, req, opts...)
		})
		if err != nil {
			return nil, err
		}
		for _, ns := range resp.GetNamespaces() {
			id, state := ns.GetNamespace(), ns.GetState()
			if ns.GetEndpoints().GetGrpcAddress() == "" || ns.GetSpec().GetMtlsAuth().GetEnabled() || state != resourcepb.ResourceState_RESOURCE_STATE_ACTIVE && state != resourcepb.ResourceState_RESOURCE_STATE_UPDATING {
				continue
			}
			t := namespaceTarget(sn.cfg, id)
			t.Description = ns.GetSpec().GetDescription()
			targets = append(targets, t)
		}
		if resp.GetNextPageToken() == "" {
			return targets, nil
		}
		req.PageToken = resp.GetNextPageToken()
	}
}

// userTokenFailed reports whether err is the tool error of a call that got no Temporal token.
func userTokenFailed(err error) bool {
	var te *toolError
	return errors.As(err, &te) && temporal.UserTokenFailed(te.Message)
}

func (cloudNamespaces) checkRead(ctx context.Context, clients *temporal.Clients, t *config.Target) error {
	_, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.DescribeNamespaceResponse, error) {
		return clients.Client(t.Name).WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: t.Namespace}, opts...)
	})
	return err
}

func (cloudNamespaces) checksRead() bool { return true }
