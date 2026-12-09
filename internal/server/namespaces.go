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
	"go.temporal.io/sdk/client"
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

// targetName returns the name of the target that a tool call's target argument arg names in cfg: with a token exchange
// config, arg itself if it is a namespace ID, and otherwise the name of the target that cfg.Lookup finds. It returns
// false if arg names no target.
func targetName(cfg *config.Config, arg string) (string, bool) {
	if cfg.TokenExchange != nil && config.NamespaceID.MatchString(arg) {
		return arg, true
	}
	t, ok := cfg.Lookup(arg)
	if !ok {
		return "", false
	}
	return t.Name, true
}

// namespaceView returns the view of sn, with a token exchange config, for the tool call req: its one target is the
// namespace that targetName finds for req's target argument, and has a client.
// It returns sn if req has no target argument, and a view with no targets if the argument names no namespace.
func namespaceView(ctx context.Context, sn *snapshot, req *mcp.CallToolRequest) (*snapshot, error) {
	arg := targetArgument(req)
	if arg == nil {
		return sn, nil
	}
	id, ok := targetName(sn.cfg, *arg)
	if !ok {
		return sn.view(nil, sn.clients), nil
	}
	t := namespaceTarget(sn.cfg, id)
	clients, err := sn.clients.Namespace(ctx, t)
	if err != nil {
		return nil, temporalError(err, &t, &peer.Peer{}, temporalServer)
	}
	return sn.view([]config.Target{t}, clients), nil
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

// readableNamespaces returns the namespaces that listNamespaces returns, less those whose DescribeNamespace call fails.
// It logs each failure other than a denial, and returns the first as a toolError that names its namespace. Its error,
// with which it logs nothing, is that of GetNamespaces, ctx's if ctx is done once the DescribeNamespace calls return, or
// else that of a DescribeNamespace call for which the caller's access token could not be exchanged. That failure is the
// caller's and not the namespace's, so it also stops the other calls.
func readableNamespaces(ctx context.Context, sn *snapshot, logger *slog.Logger) ([]config.Target, *toolError, error) {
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
			if errs[i] = describeNamespace(ctx, clients.Client(t.Name), t); exchangeFailed(errs[i]) {
				stop()
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if i := slices.IndexFunc(errs, exchangeFailed); i >= 0 {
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

// exchangeFailed reports whether err is the tool error of a call for which the caller's access token could not be
// exchanged for a Temporal token.
func exchangeFailed(err error) bool {
	var te *toolError
	return errors.As(err, &te) && te.Message == temporal.TokenExchangeFailed
}

func describeNamespace(ctx context.Context, cl client.Client, t *config.Target) error {
	_, err := callTemporal(ctx, t, func(ctx context.Context, opts ...grpc.CallOption) (*workflowservice.DescribeNamespaceResponse, error) {
		return cl.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: t.Namespace}, opts...)
	})
	return err
}

// checkReadable returns, with a token exchange config, the error of DescribeNamespace on t, so that a tool uses t's
// workflows and codec from config only for a caller that Temporal Cloud lets read t.
func checkReadable(ctx context.Context, cfg *config.Config, clients *temporal.Clients, t *config.Target) error {
	if cfg.TokenExchange == nil {
		return nil
	}
	return describeNamespace(ctx, clients.Client(t.Name), t)
}
