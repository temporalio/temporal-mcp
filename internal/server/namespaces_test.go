package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/cloud-sdk/api/cloudservice/v1"
	namespacepb "go.temporal.io/cloud-sdk/api/namespace/v1"
	resourcepb "go.temporal.io/cloud-sdk/api/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

func (f *fakeCloudService) GetNamespaces(ctx context.Context, req *cloudservice.GetNamespacesRequest) (*cloudservice.GetNamespacesResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("GetNamespaces[%s] %s %s", req.GetPageToken(), strings.Join(md.Get("authorization"), ","), strings.Join(md.Get(temporal.ToolCallNameHeader), ",")))
	f.callIDs = append(f.callIDs, strings.Join(md.Get(temporal.ToolCallIDHeader), ","))
	if f.err != nil {
		return nil, f.err
	}
	start, _ := strconv.Atoi(req.GetPageToken())
	end := min(start+2, len(f.namespaces))
	resp := &cloudservice.GetNamespacesResponse{Namespaces: f.namespaces[start:end]}
	if end < len(f.namespaces) {
		resp.NextPageToken = strconv.Itoa(end)
	}
	return resp, nil
}

func TestTokenExchange(t *testing.T) {
	clientKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	pkcs8, err := x509.MarshalPKCS8PrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(dir, "client.key")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
		t.Fatal(err)
	}
	// The callers are alice, whose Temporal token may read every namespace but billing.acct1, erin, whose token may read
	// none, and bob, carol, dave, frank and grace, whose exchanges fail: the provider refuses bob's, is unavailable to
	// carol, rate-limits dave, refuses frank's after his first 4, and rate-limits grace, asking her to retry after 60
	// seconds the first time and at a date a minute ahead after that.
	var (
		mu                              sync.Mutex
		issuer                          string
		callers                         = map[string]string{}
		exchanges                       = map[string]int{}
		rpcs, ids                       []string
		flakyUp, shutdownDuringDescribe atomic.Bool
		codecRequests                   atomic.Int64
	)
	issuer, sign := newTestIssuer(t, func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		form := maps.Clone(r.PostForm)
		subject, assertion := form.Get("subject_token"), form.Get("client_assertion")
		delete(form, "subject_token")
		delete(form, "client_assertion")
		if want := (url.Values{
			"grant_type":            {"urn:ietf:params:oauth:grant-type:token-exchange"},
			"subject_token_type":    {"urn:ietf:params:oauth:token-type:access_token"},
			"requested_token_type":  {"urn:ietf:params:oauth:token-type:access_token"},
			"audience":              {"https://saas-api.tmprl.cloud"},
			"client_id":             {"temporal-mcp"},
			"client_assertion_type": {"urn:ietf:params:oauth:client-assertion-type:jwt-bearer"},
		}); !reflect.DeepEqual(form, want) {
			t.Errorf("token request form = %v, want %v", form, want)
		}
		var claims jwt.Claims
		var aud struct {
			Aud any `json:"aud"`
		}
		tok, err := jwt.ParseSigned(assertion, []jose.SignatureAlgorithm{jose.RS256})
		if err == nil {
			err = tok.Claims(&clientKey.PublicKey, &claims, &aud)
		}
		if err == nil {
			err = claims.Validate(jwt.Expected{Issuer: "temporal-mcp", Subject: "temporal-mcp", Time: time.Now()})
		}
		if err != nil || aud.Aud != issuer || claims.ID == "" || claims.IssuedAt == nil || claims.Expiry == nil || claims.Expiry.Time().After(claims.IssuedAt.Time().Add(5*time.Minute)) {
			t.Errorf("client assertion claims = %+v, aud %v, err %v; want the client's, for the issuer alone, lasting at most 5 minutes", claims, aud.Aud, err)
		}
		caller := callers[subject]
		mu.Lock()
		exchanges[caller]++
		n := exchanges[caller]
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case caller == "alice" || caller == "erin":
			fmt.Fprintf(w, `{"access_token":"%s-temporal-token","issued_token_type":"urn:ietf:params:oauth:token-type:access_token","token_type":"Bearer","expires_in":3600}`, caller)
		case caller == "frank" && n <= 4:
			// Without expires_in no token is reused, so one exchange succeeds for each GetNamespaces page.
			io.WriteString(w, `{"access_token":"frank-temporal-token","issued_token_type":"urn:ietf:params:oauth:token-type:access_token","token_type":"Bearer"}`)
		case caller == "bob" || caller == "frank":
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":"invalid_grant","error_description":"user is not a member of the Temporal account","detail":"raw-body-marker"}`)
		case caller == "carol":
			w.WriteHeader(http.StatusServiceUnavailable)
		case caller == "dave":
			w.WriteHeader(http.StatusTooManyRequests)
		case caller == "grace" && n == 1:
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
		case caller == "grace":
			w.Header().Set("Retry-After", time.Now().Add(time.Minute).UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			t.Errorf("subject_token = %q, want a caller's access token", subject)
		}
	})

	// One Temporal server at 127.0.0.1 stands for every namespace, and it checks that each namespace's TLS handshake asks
	// for the namespace's own endpoint's host.
	cert, certPEM, keyPEM := newCertificate(t, "*.acct1.tmprl.cloud")
	serverCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	serverCtx, shutdownServer := context.WithCancel(t.Context())
	frontend := listen(t)
	serve(t, frontend, fakeWorkflowService{}, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{serverCert}})),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if info.FullMethod == workflowservice.WorkflowService_DescribeNamespace_FullMethodName && shutdownDuringDescribe.CompareAndSwap(true, false) {
				shutdownServer()
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			md, _ := metadata.FromIncomingContext(ctx)
			namespace := ""
			if r, ok := req.(interface{ GetNamespace() string }); ok {
				namespace = r.GetNamespace()
			}
			token := strings.Join(md.Get("authorization"), ",")
			if token != "Bearer alice-temporal-token" && token != "Bearer erin-temporal-token" {
				t.Errorf("%s: authorization %q, want alice's or erin's Temporal token", info.FullMethod, token)
			}
			p, _ := peer.FromContext(ctx)
			if name := p.AuthInfo.(credentials.TLSInfo).State.ServerName; namespace != "" && name != namespace+".tmprl.cloud" {
				t.Errorf("%s: TLS server name = %q, want %q", namespace, name, namespace+".tmprl.cloud")
			}
			if got, want := strings.Join(md.Get("client-version"), ","), "0 (transport=http; sso=true; issuer=127.0.0.1; credential=token_exchange)"; got != want {
				t.Errorf("%s: client-version %q, want %q", info.FullMethod, got, want)
			}
			mu.Lock()
			defer mu.Unlock()
			rpcs = append(rpcs, fmt.Sprintf("%s %s %s", info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:], namespace, token))
			ids = append(ids, strings.Join(md.Get(temporal.ToolCallIDHeader), ","))
			switch {
			case namespace != "" && (token != "Bearer alice-temporal-token" || namespace == "billing.acct1"):
				return nil, status.Error(codes.PermissionDenied, "no read access")
			case info.FullMethod == workflowservice.WorkflowService_DescribeNamespace_FullMethodName && namespace == "flaky.acct1" && !flakyUp.Load():
				return nil, status.Error(codes.Unavailable, "flaky is down")
			case info.FullMethod == workflowservice.WorkflowService_CountWorkflowExecutions_FullMethodName:
				return &workflowservice.CountWorkflowExecutionsResponse{Count: 1}, nil
			}
			return handler(ctx, req)
		}))
	local := frontend.Addr().String()
	closed := listen(t)
	closed.Close()
	// Every namespace's own endpoint is the fake server, except orders.acct1's, so only its address reaches the server.
	t.Cleanup(func() { namespaceAddress = func(id string) string { return id + ".tmprl.cloud:7233" } })
	namespaceAddress = func(id string) string {
		if id == "orders.acct1" {
			return closed.Addr().String()
		}
		return local
	}
	// With one DescribeNamespace call at a time, a call that stops the listing leaves the others queued.
	describesAtOnce := maxConcurrentDescribes
	t.Cleanup(func() { maxConcurrentDescribes = describesAtOnce })
	maxConcurrentDescribes = 1
	namespace := func(id string, state resourcepb.ResourceState, address string) *namespacepb.Namespace {
		return &namespacepb.Namespace{Namespace: id, State: state, Spec: &namespacepb.NamespaceSpec{Description: id + " namespace."}, Endpoints: &namespacepb.Endpoints{GrpcAddress: address}}
	}
	active := resourcepb.ResourceState_RESOURCE_STATE_ACTIVE
	dual := namespace("dual.acct1", active, "us-east-1.aws.api.temporal.io:7233")
	dual.Spec.MtlsAuth = &namespacepb.MtlsAuthSpec{Enabled: true}
	cloud := &fakeCloudService{namespaces: []*namespacepb.Namespace{
		namespace("orders.acct1", active, "orders.acct1.tmprl.cloud:7233"),
		namespace("payments.acct1", active, "payments.acct1.tmprl.cloud:7233"),
		namespace("billing.acct1", active, "billing.acct1.tmprl.cloud:7233"),
		namespace("flaky.acct1", resourcepb.ResourceState_RESOURCE_STATE_UPDATING, "flaky.acct1.tmprl.cloud:7233"),
		namespace("deleting.acct1", resourcepb.ResourceState_RESOURCE_STATE_DELETING, "deleting.acct1.tmprl.cloud:7233"),
		namespace("no-api-keys.acct1", active, ""),
		dual,
	}}
	cloudOps := listen(t)
	gs := grpc.NewServer()
	cloudservice.RegisterCloudServiceServer(gs, cloud)
	go gs.Serve(cloudOps)
	t.Cleanup(gs.Stop)
	codecServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		codecRequests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"payloads":[]}`)
	}))
	t.Cleanup(codecServer.Close)

	cfg, err := config.Parse(fmt.Appendf(nil, `listen: 127.0.0.1:0
allow_writes: true
codecs:
  orders: {endpoint: %s}
token_exchange:
  resource: https://mcp.example.com/mcp
  required_scopes: [temporal.read]
  client_id: temporal-mcp
  private_key: {file: %q}
namespaces:
  orders.acct1:
    aliases: [orders]
    codec: orders
    payload_handling: passthrough
    payload_redaction_server: %[1]s/redact
    workflows: [{type: OrderBackfillWorkflow, task_queue: orders}]
    address: %[3]s
`, codecServer.URL, keyPath, local), "")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Auth.Issuer = issuer
	logs, records := filepath.Join(dir, "error.log"), filepath.Join(dir, "audit.log")
	var files [2]*os.File
	for i, path := range []string{logs, records} {
		if files[i], err = os.Create(path); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { files[i].Close() })
	}
	logger := slog.New(slog.NewTextHandler(files[0], nil))
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	clients, err := temporal.NewClients(cfg, "http", "test", "0", logger, temporal.WithRootCAs(pool), temporal.WithPlaintextCloudOpsAPI(cloudOps.Addr().String()))
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewServer(serverCtx, t.Context(), "temporal", "0", cfg, clients, newRenderer(t, cfg, logger), files[1], logger)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(NewMux(s.Server, cfg, logger))
	t.Cleanup(srv.Close)
	sessions := map[string]*mcp.ClientSession{}
	for _, caller := range []string{"alice", "erin", "bob", "carol", "dave", "frank", "grace"} {
		token := sign(map[string]any{"email": caller + "@acme.example", "aud": "https://mcp.example.com/mcp"})
		callers[token] = caller
		if sessions[caller], err = mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: srv.URL + "/mcp", HTTPClient: &http.Client{Transport: bearer(token)}}, nil); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sessions[caller].Close() })
	}
	resp, err := (&http.Client{Transport: bearer(sign(map[string]any{"aud": "operator"}))}).Post(srv.URL+"/mcp", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got := resp.Header.Get("WWW-Authenticate"); resp.StatusCode != http.StatusUnauthorized || !strings.Contains(got, `error="invalid_token"`) {
		t.Errorf("token for an audience other than the resource: status %d, WWW-Authenticate %q; want 401 with invalid_token", resp.StatusCode, got)
	}
	call := func(caller, tool string, args map[string]any) *mcp.CallToolResult {
		res, err := sessions[caller].CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	text := func(res *mcp.CallToolResult) string { return res.Content[0].(*mcp.TextContent).Text }
	// listTargets returns the names, aliases, descriptions and payload handling of the targets that
	// list_available_targets lists for caller, and the error with which it reports them incomplete.
	listTargets := func(caller string) ([]string, any) {
		var out struct {
			Result struct {
				Targets []targetInfo
				Error   any
			}
			Complete bool
		}
		if err := json.Unmarshal([]byte(text(call(caller, "list_available_targets", nil))), &out); err != nil {
			t.Fatal(err)
		}
		if out.Complete != (out.Result.Error == nil) {
			t.Errorf("list_available_targets: complete %v with error %v", out.Complete, out.Result.Error)
		}
		targets := []string{}
		for _, ti := range out.Result.Targets {
			targets = append(targets, fmt.Sprintf("%s %v %q %s", ti.Name, ti.Aliases, ti.Description, ti.PayloadHandling))
		}
		return targets, out.Result.Error
	}
	// count returns how many Temporal calls, each a method, a namespace and a token, start with prefix.
	count := func(prefix string) int {
		mu.Lock()
		defer mu.Unlock()
		return len(slices.DeleteFunc(slices.Clone(rpcs), func(r string) bool { return !strings.HasPrefix(r, prefix) }))
	}
	// cloudCalls returns the Cloud Ops calls since it last ran.
	cloudCalls := func() []string {
		cloud.mu.Lock()
		defer cloud.mu.Unlock()
		calls := cloud.calls
		cloud.calls = nil
		return calls
	}
	// oneCallID fails unless every Temporal and Cloud Ops call since it last ran carried the same tool call ID.
	oneCallID := func(toolCall string) {
		mu.Lock()
		cloud.mu.Lock()
		got := slices.Concat(ids, cloud.callIDs)
		ids, cloud.callIDs = nil, nil
		cloud.mu.Unlock()
		mu.Unlock()
		if len(got) == 0 || got[0] == "" || slices.ContainsFunc(got, func(id string) bool { return id != got[0] }) {
			t.Errorf("%s: %s of its Temporal and Cloud Ops calls = %q, want one ID on every call", toolCall, temporal.ToolCallIDHeader, got)
		}
	}
	readLog := func() string {
		log, err := os.ReadFile(logs)
		if err != nil {
			t.Fatal(err)
		}
		return string(log)
	}
	stages := func(res *mcp.CallToolResult) []stage {
		var check struct {
			Result struct{ Stages []stage }
		}
		if err := json.Unmarshal([]byte(text(res)), &check); err != nil {
			t.Fatal(err)
		}
		return check.Result.Stages
	}
	denied := map[string]any{"code": "permission_denied", "message": "no read access", "retryable": false}

	list, err := sessions["alice"].ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var tools []string
	for _, tool := range list.Tools {
		tools = append(tools, tool.Name)
	}
	if want := slices.Sorted(slices.Values(s.tools)); !reflect.DeepEqual(slices.Sorted(slices.Values(tools)), want) {
		t.Errorf("tools = %v, want every tool %v", tools, want)
	}
	// Each call lists and describes the namespaces afresh.
	orders, payments := `orders.acct1 [orders] "orders.acct1 namespace." passthrough`, `payments.acct1 [] "payments.acct1 namespace." omit`
	flakyDown := map[string]any{"code": "temporal_unavailable", "message": "flaky.acct1: the Temporal server reported: flaky is down", "retryable": true}
	for range 2 {
		targets, listErr := listTargets("alice")
		oneCallID("list_available_targets")
		if want := []string{orders, payments}; !reflect.DeepEqual(targets, want) || !reflect.DeepEqual(listErr, flakyDown) {
			t.Errorf("targets = %q, error %v; want %q, and %v", targets, listErr, want, flakyDown)
		}
	}
	page := func(token string) string {
		return "GetNamespaces[" + token + "] Bearer alice-temporal-token list_available_targets"
	}
	if got, want := cloudCalls(), slices.Repeat([]string{page(""), page("2"), page("4"), page("6")}, 2); !reflect.DeepEqual(got, want) {
		t.Errorf("Cloud Ops calls = %q, want %q", got, want)
	}
	for _, c := range []struct {
		namespace string
		want      int
	}{{"orders.acct1", 2}, {"payments.acct1", 2}, {"billing.acct1", 2}, {"flaky.acct1", 2 * (1 + len(retryDelays))}, {"deleting.acct1", 0}, {"no-api-keys.acct1", 0}, {"dual.acct1", 0}} {
		if got := count("DescribeNamespace " + c.namespace + " "); got != c.want {
			t.Errorf("DescribeNamespace calls on %s = %d, want %d", c.namespace, got, c.want)
		}
	}

	// While flaky.acct1 is down, a tool call goes straight to the namespace it names, listed or not, with alice's token.
	describes := count("DescribeNamespace ")
	for _, c := range []struct{ target, namespace string }{{"orders", "orders.acct1"}, {"payments.acct1", "payments.acct1"}, {"unlisted.acct1", "unlisted.acct1"}} {
		if res := call("alice", "count_workflows", map[string]any{"target": c.target}); res.IsError {
			t.Errorf("count_workflows on %s: %s", c.target, text(res))
		}
		oneCallID("count_workflows on " + c.target)
		if got := count("CountWorkflowExecutions " + c.namespace + " Bearer alice-temporal-token"); got != 1 {
			t.Errorf("CountWorkflowExecutions calls on %s with alice's Temporal token = %d, want 1", c.namespace, got)
		}
	}
	if got := count("DescribeNamespace ") - describes; got != 0 {
		t.Errorf("count_workflows made %d DescribeNamespace calls, want none", got)
	}
	if got := cloudCalls(); len(got) != 0 {
		t.Errorf("count_workflows made Cloud Ops calls %q, want none", got)
	}
	calls := count("")
	for _, target := range []string{"payments", "payments.acct1.tmprl.cloud"} {
		if got, want := errorContent(t, call("alice", "count_workflows", map[string]any{"target": target})), map[string]any{"code": "not_found", "message": fmt.Sprintf("unknown target %q", target), "retryable": false}; !reflect.DeepEqual(got, want) {
			t.Errorf("count_workflows on %s = %v, want %v", target, got, want)
		}
	}
	if got := count("") - calls; got != 0 {
		t.Errorf("count_workflows on names that are not namespace IDs made %d Temporal calls, want none", got)
	}
	audited, err := os.ReadFile(records)
	if err != nil {
		t.Fatal(err)
	}
	var recs []string
	for line := range bytes.Lines(audited) {
		var rec struct {
			Subject, Tool, Target, Outcome string
			TemporalCalls                  int `json:"temporal_calls"`
		}
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Fatal(err)
		}
		if rec.Tool == "count_workflows" {
			recs = append(recs, fmt.Sprintf("%s %s %s %d", rec.Subject, rec.Target, rec.Outcome, rec.TemporalCalls))
		}
	}
	if want := []string{"alice orders.acct1 ok 1", "alice payments.acct1 ok 1", "alice unlisted.acct1 ok 1", "alice payments not_found 0", "alice payments.acct1.tmprl.cloud not_found 0"}; !reflect.DeepEqual(recs, want) {
		t.Errorf("audit records of count_workflows = %q, want the namespaces the calls went to, or else the names they gave: %q", recs, want)
	}

	// A tool uses a namespace's workflows and codec from config only for a caller that Temporal Cloud lets read it.
	for _, tool := range []string{"count_workflows", "list_startable_workflows"} {
		if got := errorContent(t, call("alice", tool, map[string]any{"target": "billing.acct1"})); !reflect.DeepEqual(got, denied) {
			t.Errorf("%s on a namespace the caller may not read = %v, want %v", tool, got, denied)
		}
	}
	describes = count("DescribeNamespace orders.acct1 ")
	if res := call("alice", "list_startable_workflows", map[string]any{"target": "orders.acct1"}); !strings.Contains(text(res), `"type":"OrderBackfillWorkflow"`) {
		t.Errorf("list_startable_workflows = %s, want the namespace's workflow", text(res))
	}
	if got := count("DescribeNamespace orders.acct1 ") - describes; got != 1 {
		t.Errorf("list_startable_workflows made %d DescribeNamespace calls, want 1", got)
	}
	if res := call("alice", "list_startable_workflows", map[string]any{"target": "payments.acct1"}); strings.Contains(text(res), "OrderBackfillWorkflow") {
		t.Errorf("list_startable_workflows on a namespace without settings = %s, want no workflows", text(res))
	}
	res := call("alice", "start_workflow", map[string]any{"target": "payments.acct1", "workflow_id": "w", "workflow_type": "OrderBackfillWorkflow", "input": []any{}})
	if got := errorContent(t, res); got["code"] != "not_found" {
		t.Errorf("start_workflow on a namespace without settings = %v, want not_found", got)
	}
	call("alice", "list_search_attributes", map[string]any{"target": "payments.acct1"})
	if got, want := cloudCalls(), []string{"payments.acct1 Bearer alice-temporal-token list_search_attributes"}; !reflect.DeepEqual(got, want) {
		t.Errorf("Cloud Ops calls = %q, want %q", got, want)
	}
	flakyUp.Store(true)
	if targets, listErr := listTargets("alice"); !reflect.DeepEqual(targets, []string{orders, payments, `flaky.acct1 [] "flaky.acct1 namespace." omit`}) || listErr != nil {
		t.Errorf("once flaky.acct1 is up: targets = %q, error %v; want it too, and no error", targets, listErr)
	}
	cloudCalls()
	if st := stages(call("alice", "check_connection", map[string]any{"target": "orders"})); len(st) != 4 || st[2].Status != "ok" || st[3].Status != "ok" {
		t.Errorf("check_connection on orders = %+v, want codec and redaction stages that succeeded", st)
	}

	// erin may list every namespace but read none.
	cloud.mu.Lock()
	cloud.err = throttledFor("slow down", time.Minute)
	cloud.mu.Unlock()
	if got, want := errorContent(t, call("erin", "list_available_targets", nil)), map[string]any{"code": "rate_limited", "message": "slow down", "retryable": true}; !reflect.DeepEqual(got, want) {
		t.Errorf("list_available_targets while GetNamespaces fails = %v, want %v", got, want)
	}
	cloud.mu.Lock()
	cloud.err = nil
	cloud.mu.Unlock()
	if targets, listErr := listTargets("erin"); len(targets) != 0 || listErr != nil {
		t.Errorf("for a caller who may read no namespace: targets = %q, error %v; want none, and no error", targets, listErr)
	}
	if got := errorContent(t, call("erin", "count_workflows", map[string]any{"target": "orders.acct1"})); !reflect.DeepEqual(got, denied) {
		t.Errorf("count_workflows on a namespace the caller may not read = %v, want %v", got, denied)
	}
	if got := len(cloudCalls()); got != 1+4 {
		t.Errorf("%d Cloud Ops calls for erin, want 5: the failed one, then every page", got)
	}
	codecBefore := codecRequests.Load()
	// A namespace without a codec or redaction server gets the same stages, so they do not reveal whether the namespace has one.
	for _, target := range []string{"orders.acct1", "payments.acct1"} {
		const notRun = "not run because the namespace stage did not succeed"
		if st := stages(call("erin", "check_connection", map[string]any{"target": target})); len(st) != 4 || st[1].Status != "failed" || st[2].Status != "skipped" || reason(st[2]) != notRun || st[3].Status != "skipped" || reason(st[3]) != notRun {
			t.Errorf("check_connection on %s, which the caller may not read = %+v, want a failed namespace stage and skipped codec and redaction stages", target, st)
		}
	}
	for _, workflowType := range []string{"OrderBackfillWorkflow", "UnknownWorkflow"} {
		res := call("erin", "start_workflow", map[string]any{"target": "orders.acct1", "workflow_id": "w", "workflow_type": workflowType, "input": []any{map[string]any{"order_ids": []any{"a"}}}})
		if got := errorContent(t, res); !reflect.DeepEqual(got, denied) {
			t.Errorf("start_workflow of %s on a namespace the caller may not read = %v, want %v", workflowType, got, denied)
		}
	}
	if got := codecRequests.Load() - codecBefore; got != 0 {
		t.Errorf("erin's denied calls made %d codec requests, want none", got)
	}

	// A call whose caller's access token cannot be exchanged fails and reaches no Temporal server. The provider refuses
	// frank's exchange once GetNamespaces has listed the namespaces, which fails the whole listing.
	calls = count("")
	for _, c := range []struct {
		caller, code string
		retryable    bool
	}{{"bob", "permission_denied", false}, {"carol", "temporal_unavailable", true}, {"dave", "rate_limited", true}, {"frank", "permission_denied", false}, {"grace", "rate_limited", true}} {
		exchangeFailed := map[string]any{"code": c.code, "message": "your access token could not be exchanged for a Temporal token; the cause is in this server's log", "retryable": c.retryable}
		for _, tc := range []struct {
			tool string
			args map[string]any
		}{{"list_available_targets", nil}, {"count_workflows", map[string]any{"target": "orders"}}} {
			if got := errorContent(t, call(c.caller, tc.tool, tc.args)); !reflect.DeepEqual(got, exchangeFailed) {
				t.Errorf("%s for %s, whose exchange fails = %v, want %v", tc.tool, c.caller, got, exchangeFailed)
			}
		}
	}
	if got := count("") - calls; got != 0 {
		t.Errorf("calls whose exchange failed reached Temporal %d times, want none", got)
	}
	// alice and erin reuse their Temporal tokens. An unavailable provider fails each of carol's attempts, which the tools
	// retry, and a rate-limiting one each of dave's, which they retry until the doubling wait would end past
	// callTimeout. frank's refusal stops the DescribeNamespace calls still queued, so they send no more exchanges. The
	// provider asks grace to wait past callTimeout, so each of her calls makes one exchange and fails.
	throttleRetries := 0
	for spent := time.Duration(0); spent+retryDelays[0]<<throttleRetries < callTimeout; throttleRetries++ {
		spent += retryDelays[0] << throttleRetries
	}
	mu.Lock()
	if want := map[string]int{"alice": 1, "erin": 1, "bob": 2, "carol": 2 * (1 + len(retryDelays)), "dave": 2 * (1 + throttleRetries), "frank": 4 + 1 + 1, "grace": 1 + 1}; !reflect.DeepEqual(exchanges, want) {
		t.Errorf("exchanges of each caller's access token = %v, want %v", exchanges, want)
	}
	mu.Unlock()
	if log := readLog(); !strings.Contains(log, "invalid_grant") || !strings.Contains(log, `msg="cannot describe namespace" namespace=flaky.acct1`) {
		t.Errorf("error log %q, want the provider's error, and flaky.acct1's", log)
	}

	// Shutting down while list_available_targets describes namespaces fails the call as shutting down and logs nothing.
	failures := strings.Count(readLog(), `msg="cannot describe namespace"`)
	shutdownDuringDescribe.Store(true)
	if got, want := errorContent(t, call("alice", "list_available_targets", nil)), map[string]any{"code": "server_shutting_down", "message": errServerShutdown.Error(), "retryable": true}; !reflect.DeepEqual(got, want) {
		t.Errorf("list_available_targets during shutdown = %v, want %v", got, want)
	}
	log := readLog()
	if strings.Count(log, `msg="cannot describe namespace"`) != failures {
		t.Errorf("error log after shutdown %q, want no new cannot describe namespace lines", log)
	}
	for _, secret := range []string{"eyJ", "temporal-token", "raw-body-marker", "PRIVATE KEY"} {
		if strings.Contains(log, secret) {
			t.Errorf("error log %q contains %q", log, secret)
		}
	}
}
