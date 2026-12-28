// Package temporal provides one Temporal client per target, plus a Cloud Ops API
// client for each Temporal Cloud target with an API key, or one for a token exchange
// config, and limits the calls each tool can make through them. Each call's API key
// or Temporal token comes from a credential that sees the caller, or, for a token
// exchange config with --stdio, from the server's own sign-in to Temporal Cloud.
package temporal

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"go.temporal.io/cloud-sdk/api/cloudservice/v1"
	"go.temporal.io/cloud-sdk/cloudclient"
	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/identity"
)

// Clients holds a Temporal client for each target.
type Clients struct {
	name   string
	mu     sync.Mutex
	byName map[string]client.Client
	cloud  map[string]*cloudclient.Client
	// With a token exchange config: the Cloud Ops API client, and how to dial a namespace.
	ops  *cloudclient.Client
	dial func(config.Target) (client.Client, error)
	// signInCred, with a token exchange config with --stdio, is the credential of every call.
	signInCred credential
}

// An Option changes how NewClients connects. Options other than WithSignIn are for tests.
type Option func(*options)

type options struct {
	rootCAs         *x509.CertPool
	cloudOpsAddress string
	signIn          *identity.SignIn
}

// WithSignIn makes the clients of a token exchange config with --stdio, which has no auth section, call Temporal
// Cloud with the access tokens of s.
func WithSignIn(s *identity.SignIn) Option {
	return func(o *options) { o.signIn = s }
}

// WithRootCAs makes the clients trust only the CAs in pool, rather than the system's, when they connect to targets over TLS.
func WithRootCAs(pool *x509.CertPool) Option {
	return func(o *options) { o.rootCAs = pool }
}

// WithPlaintextCloudOpsAPI makes the clients call the Temporal Cloud Ops API at address, in plaintext, rather than at its public endpoint.
func WithPlaintextCloudOpsAPI(address string) Option {
	return func(o *options) { o.cloudOpsAddress = address }
}

// NewClients returns the clients for cfg's targets or, with a token exchange
// config, a Cloud Ops API client, and Temporal clients that Namespace creates.
// Their calls carry name in the client-name header, the ToolCallIDHeader and
// ToolCallNameHeader headers WithTool describes, and version followed by the
// modes in the client-version header, such as
// "1.4.0 (transport=https; sso=true; issuer=id.example.com; credential=api_key)",
// where transport is mcpTransport (stdio, http or https), sso and issuer come
// from cfg.Auth, or from Temporal Cloud's issuer for a token exchange config, with
// the issuer's host escaped by escapeIssuer, and credential is
// api_key, mtls, token_exchange or none. The gRPC user agent starts with name, a
// slash and the client-version. The clients log to logger. It fails if a client
// certificate cannot be loaded, if a target's address cannot be parsed, or if a
// Cloud Ops API client cannot be created, and then closes the clients it created.
func NewClients(cfg *config.Config, mcpTransport, name, version string, logger *slog.Logger, opts ...Option) (*Clients, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	sso := "sso=false"
	if cfg.Auth != nil || cfg.TokenExchange != nil {
		issuer := config.TemporalCloudIssuer
		if cfg.Auth != nil {
			issuer = cfg.Auth.Issuer
		}
		u, _ := url.Parse(issuer)
		sso = "sso=true; issuer=" + escapeIssuer(u.Hostname())
	}
	c := &Clients{name: name, byName: map[string]client.Client{}, cloud: map[string]*cloudclient.Client{}}
	if e := cfg.TokenExchange; e != nil {
		var cred credential
		if cfg.Auth != nil {
			cred = exchangeCredential(identity.TokenExchange(cfg.Auth, e, logger))
		} else {
			cred = signInCredential(o.signIn.Token)
			c.signInCred = cred
		}
		clientVersion := fmt.Sprintf("%s (transport=%s; %s; credential=token_exchange)", version, mcpTransport, sso)
		c.dial = func(t config.Target) (client.Client, error) {
			return lazyClient(t, name, clientVersion, cred, o.rootCAs, logger)
		}
		ops, err := cloudOpsClient(config.Target{}, name, clientVersion, cred, o.cloudOpsAddress)
		if err != nil {
			return nil, err
		}
		c.ops = ops
		return c, nil
	}
	var errs []error
	for i, t := range cfg.Targets {
		credentialMode := "none"
		cred := apiKeyCredential(t.APIKey, logger)
		switch {
		case t.APIKey != nil:
			credentialMode = "api_key"
		case t.TLS != nil:
			credentialMode = "mtls"
		}
		clientVersion := fmt.Sprintf("%s (transport=%s; %s; credential=%s)", version, mcpTransport, sso, credentialMode)
		if t.TLS != nil {
			if err := t.TLS.Check(logger); err != nil {
				errs = append(errs, fmt.Errorf("targets[%d]: tls: %w", i, err))
				continue
			}
		}
		cl, err := lazyClient(t, name, clientVersion, cred, o.rootCAs, logger)
		if err != nil {
			errs = append(errs, fmt.Errorf("targets[%d]: address: %w", i, err))
			continue
		}
		c.byName[t.Name] = cl
		if cred != nil && IsCloud(&t) {
			ops, err := cloudOpsClient(t, name, clientVersion, cred, o.cloudOpsAddress)
			if err != nil {
				errs = append(errs, fmt.Errorf("targets[%d]: %w", i, err))
				continue
			}
			c.cloud[t.Name] = ops
		}
	}
	if err := errors.Join(errs...); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// escapeIssuer percent-encodes the bytes of issuer that a gRPC header cannot
// carry (those outside printable ASCII), the space, semicolon and parentheses
// that delimit the client-version's fields, and %, so that the result decodes
// back to issuer exactly.
func escapeIssuer(issuer string) string {
	var b strings.Builder
	for i := 0; i < len(issuer); i++ {
		if c := issuer[i]; c <= ' ' || c > '~' || strings.IndexByte("%;()", c) >= 0 {
			fmt.Fprintf(&b, "%%%02X", c)
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// Close closes the clients' connections, which fails the calls in progress through them.
func (c *Clients) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cl := range c.byName {
		cl.Close()
	}
	for _, ops := range c.cloud {
		ops.Close()
	}
	if c.ops != nil {
		c.ops.Close()
	}
}

// SignIn, with a token exchange config with --stdio, signs in to Temporal Cloud unless the server has a login already,
// failing as a Temporal call made without a login would. With other configs, it does nothing.
func (c *Clients) SignIn(ctx context.Context) error {
	if c.signInCred == nil {
		return nil
	}
	_, err := c.signInCred(ctx, nil, nil)
	return err
}

// maxNamespaces is the most namespaces whose clients Clients keeps between tool calls with a token exchange config.
const maxNamespaces = 100

// Namespace returns, with a token exchange config, the clients for one tool call on the namespace t: c's Cloud Ops API
// client and a client that dials t with the caller's Temporal token, which c keeps for later calls while it keeps
// clients for fewer than maxNamespaces namespaces, and otherwise closes once ctx is done. It fails if t's address
// cannot be parsed.
func (c *Clients) Namespace(ctx context.Context, t config.Target) (*Clients, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cl, ok := c.byName[t.Name]
	if !ok {
		var err error
		if cl, err = c.dial(t); err != nil {
			return nil, err
		}
		if len(c.byName) < maxNamespaces {
			c.byName[t.Name] = cl
		} else {
			context.AfterFunc(ctx, cl.Close)
		}
	}
	return &Clients{name: c.name, byName: map[string]client.Client{t.Name: cl}, ops: c.ops}, nil
}

// A credential returns the API key or Temporal token for each Temporal call to target; caller is nil without auth.
type credential func(ctx context.Context, caller *identity.Caller, target *config.Target) (string, error)

func apiKeyCredential(k *config.Secret, logger *slog.Logger) credential {
	if k == nil {
		return nil
	}
	return func(ctx context.Context, _ *identity.Caller, t *config.Target) (string, error) {
		key, err := k.Read()
		if err != nil {
			logger.ErrorContext(ctx, "cannot read API key", "target", t.Name, "error", err.Error())
			return "", errors.New("this server's API key for the target could not be read; the cause is in this server's log")
		}
		return key, nil
	}
}

// tokenExchangeFailed is the message of the error of a Temporal call whose caller's access token could not be
// exchanged for a Temporal token.
const tokenExchangeFailed = "your access token could not be exchanged for a Temporal token; the cause is in this server's log"

// signInFailed begins a Temporal call's error message when the server could not sign in to Temporal Cloud. The cause
// follows it.
const signInFailed = "could not sign in to Temporal Cloud: "

// UserTokenFailed reports whether msg is the message of the error of a Temporal call that got no token, because the
// caller's access token could not be exchanged or the server could not sign in. The failure is the caller's, and not
// that of the call's target.
func UserTokenFailed(msg string) bool {
	return msg == tokenExchangeFailed || strings.HasPrefix(msg, signInFailed)
}

func exchangeCredential(exchange func(context.Context, *identity.Caller) (string, error)) credential {
	return func(ctx context.Context, caller *identity.Caller, _ *config.Target) (string, error) {
		if caller == nil {
			return "", errors.New("no caller whose access token could be exchanged for a Temporal token")
		}
		token, err := exchange(ctx, caller)
		var limited identity.ExchangeRateLimitedError
		switch {
		case err != nil && ctx.Err() != nil:
			return "", status.FromContextError(ctx.Err()).Err()
		case errors.As(err, new(identity.ExchangeRefusedError)):
			return "", status.Error(codes.PermissionDenied, tokenExchangeFailed)
		case errors.As(err, &limited):
			st := status.New(codes.ResourceExhausted, tokenExchangeFailed)
			if limited.RetryAfter > 0 {
				st, _ = st.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(limited.RetryAfter)})
			}
			return "", st.Err()
		case err != nil:
			return "", status.Error(codes.Unavailable, tokenExchangeFailed)
		}
		return token, nil
	}
}

// signInCredential returns the credential whose every call gets the access token that token returns, which needs no
// caller. A refused sign-in fails the call as PermissionDenied, as a refused exchange does, and any other failure as
// Unavailable.
func signInCredential(token func(context.Context) (string, error)) credential {
	return func(ctx context.Context, _ *identity.Caller, _ *config.Target) (string, error) {
		t, err := token(ctx)
		switch {
		case err != nil && ctx.Err() != nil:
			return "", status.FromContextError(ctx.Err()).Err()
		case errors.As(err, new(identity.SignInRefusedError)):
			return "", status.Error(codes.PermissionDenied, signInFailed+err.Error())
		case err != nil:
			return "", status.Error(codes.Unavailable, signInFailed+err.Error())
		}
		return t, nil
	}
}

func lazyClient(t config.Target, name, clientVersion string, cred credential, rootCAs *x509.CertPool, logger *slog.Logger) (client.Client, error) {
	opts := client.Options{
		HostPort:  t.Address,
		Namespace: t.Namespace,
		Logger:    tlog.NewStructuredLogger(logger),
		ConnectionOptions: client.ConnectionOptions{
			DialOptions: []grpc.DialOption{
				grpc.WithUnaryInterceptor(restrictToTool(t.Name, t.Namespace)),
				grpc.WithChainUnaryInterceptor(identify(name, clientVersion)),
				grpc.WithUserAgent(name + "/" + clientVersion),
			},
		},
	}
	if cred != nil || t.TLS != nil {
		opts.ConnectionOptions.TLS = &tls.Config{RootCAs: rootCAs, ServerName: t.TLSServerName}
	}
	if t.TLS != nil {
		opts.ConnectionOptions.TLS.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := t.TLS.Load()
			if err != nil {
				logger.Error("cannot load client certificate", "target", t.Name, "error", err.Error())
			}
			return cert, err
		}
	}
	if cred != nil {
		opts.Credentials = client.NewAPIKeyDynamicCredentials(func(ctx context.Context) (string, error) {
			return cred(ctx, identity.CallerFrom(ctx), &t)
		})
	}
	return client.NewLazyClient(opts)
}

// Client returns the client for the target with the given name.
func (c *Clients) Client(name string) client.Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byName[name]
}

// Identity returns the identity field of a Temporal request made in ctx, which
// Temporal records on the events the request causes: the name passed to
// NewClients, followed by a colon and the caller's subject when ctx has a caller.
func (c *Clients) Identity(ctx context.Context) string {
	if caller := identity.CallerFrom(ctx); caller != nil {
		return c.name + ":" + caller.Subject
	}
	return c.name
}

// CloudOps returns the Temporal Cloud Ops API client for the target with the given name, or nil if the target is not
// on Temporal Cloud or has no API key. With a token exchange config, it returns the one client for every target.
func (c *Clients) CloudOps(name string) cloudservice.CloudServiceClient {
	ops, ok := c.cloud[name]
	if c.ops != nil {
		ops, ok = c.ops, true
	}
	if !ok {
		return nil
	}
	return ops.CloudService()
}

// IsCloud reports whether t's TLS server name, or the host of its address when
// it has none, is a Temporal Cloud namespace or regional endpoint.
func IsCloud(t *config.Target) bool {
	address := cmp.Or(t.TLSServerName, strings.TrimPrefix(t.Address, "dns:///"))
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	return strings.HasSuffix(host, ".tmprl.cloud") || strings.HasSuffix(host, ".api.temporal.io")
}

// cloudOpsClient returns a client for the Cloud Ops API that calls it with cred and the same limits and identity as t's Temporal client.
func cloudOpsClient(t config.Target, name, clientVersion string, cred credential, cloudOpsAddress string) (*cloudclient.Client, error) {
	o := cloudclient.Options{
		APIKeyReader: apiKeyReader{},
		UserAgent:    name + "/" + clientVersion,
		// The tools retry an unavailable or throttling API themselves, and its retries would multiply theirs.
		DisableRetry: true,
		GRPCDialOptions: []grpc.DialOption{
			grpc.WithUnaryInterceptor(restrictToTool(t.Name, t.Namespace)),
			// An APIKeyReader error reaches the tool as Unauthenticated, so cred runs here, where its error reaches the tool unchanged.
			grpc.WithChainUnaryInterceptor(identify(name, clientVersion), func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				key, err := cred(ctx, identity.CallerFrom(ctx), &t)
				if err != nil {
					return err
				}
				return invoker(context.WithValue(ctx, credentialKey{}, key), method, req, reply, cc, opts...)
			}),
		},
	}
	if cloudOpsAddress != "" {
		o.HostPort, o.AllowInsecure = cloudOpsAddress, true
	}
	c, err := cloudclient.New(o)
	if err != nil {
		return nil, fmt.Errorf("creating the Cloud Ops API client: %w", err)
	}
	return c, nil
}

type credentialKey struct{}

type apiKeyReader struct{}

func (apiKeyReader) GetAPIKey(ctx context.Context) (string, error) {
	key, _ := ctx.Value(credentialKey{}).(string)
	return key, nil
}

type toolKey struct{}

// ToolCallIDHeader and ToolCallNameHeader are the gRPC headers that identify
// which tool call made a Temporal call.
const (
	ToolCallIDHeader   = "x-tool-call-id"
	ToolCallNameHeader = "x-tool-call-name"
)

type tool struct {
	name    string
	rpcs    []string
	targets []string
	callID  string
}

// WithTool returns a context for Temporal calls made by the named tool, which
// may call only the given Temporal RPCs (full gRPC method names) and
// only on the targets with the given names. A request with a namespace field
// must set it to the target's configured namespace; an empty one is rejected.
// RPCs whose requests lack the field, such as ListNamespaces and the Nexus
// endpoint RPCs, are limited only by the RPC list.
// A Temporal call whose context lacks a tool is rejected.
// The context keeps the tool call ID that ctx already has, or else gets a
// random ID, and every Temporal call made in it carries that ID in
// ToolCallIDHeader, with name in ToolCallNameHeader.
func WithTool(ctx context.Context, name string, rpcs, targets []string) context.Context {
	t, ok := ctx.Value(toolKey{}).(tool)
	if !ok {
		t.callID = uuid.NewString()
	}
	return context.WithValue(ctx, toolKey{}, tool{name, rpcs, targets, t.callID})
}

type callsKey struct{}

// CountCalls returns a context whose Temporal calls are counted in n: those that
// pass the limits set by WithTool, with every attempt of a retried call counted.
func CountCalls(ctx context.Context, n *atomic.Int64) context.Context {
	return context.WithValue(ctx, callsKey{}, n)
}

func identify(name, clientVersion string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		if md == nil {
			md = metadata.MD{}
		}
		md.Set("client-name", name)
		md.Set("client-version", clientVersion)
		t, _ := ctx.Value(toolKey{}).(tool)
		md.Set(ToolCallIDHeader, t.callID)
		md.Set(ToolCallNameHeader, t.name)
		return invoker(metadata.NewOutgoingContext(ctx, md), method, req, reply, cc, opts...)
	}
}

// restrictToTool limits the calls of the client for the named target and namespace. The Cloud Ops API client of a token
// exchange config has neither, and may call the namespace of any of the tool's targets, which are named after their
// namespaces.
func restrictToTool(target, namespace string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		t, ok := ctx.Value(toolKey{}).(tool)
		if !ok {
			return status.Errorf(codes.PermissionDenied, "%s was called outside a tool", method)
		}
		if !slices.Contains(t.rpcs, method) {
			return status.Errorf(codes.PermissionDenied, "tool %s is not allowed to call %s", t.name, method)
		}
		r, namespaced := req.(interface{ GetNamespace() string })
		target, namespace := target, namespace
		if target == "" && namespaced {
			target, namespace = r.GetNamespace(), r.GetNamespace()
		}
		if (target != "" || namespaced) && !slices.Contains(t.targets, target) {
			return status.Errorf(codes.PermissionDenied, "tool %s is not allowed to call target %s", t.name, target)
		}
		if namespaced && r.GetNamespace() != namespace {
			return status.Errorf(codes.PermissionDenied, "tool %s is not allowed to call namespace %q through target %s", t.name, r.GetNamespace(), target)
		}
		if n, ok := ctx.Value(callsKey{}).(*atomic.Int64); ok {
			n.Add(1)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}
