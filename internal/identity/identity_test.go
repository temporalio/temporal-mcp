package identity

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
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

	"github.com/coreos/go-oidc/v3/oidc/oidctest"
	"github.com/go-jose/go-jose/v4"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"golang.org/x/oauth2"

	"github.com/temporalio/temporal-mcp/internal/config"
)

const (
	discoveryPath = "/.well-known/openid-configuration"
	keysPath      = "/keys"
)

type fakeIssuer struct {
	*httptest.Server
	mu        sync.Mutex
	oidc      oidctest.Server
	key       *rsa.PrivateKey
	kid       string
	requests  map[string]int
	overrides map[string]http.HandlerFunc
}

func newIssuer(t *testing.T) *fakeIssuer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return newIssuerOn(t, ln)
}

func newIssuerOn(t *testing.T, ln net.Listener) *fakeIssuer {
	t.Helper()
	f := &fakeIssuer{requests: map[string]int{}, overrides: map[string]http.HandlerFunc{}}
	f.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.requests[r.URL.Path]++
		override := f.overrides[r.URL.Path]
		f.mu.Unlock()
		if override != nil {
			override(w, r)
			return
		}
		f.serveOIDC(w, r)
	}))
	f.Listener.Close()
	f.Listener = ln
	f.Start()
	t.Cleanup(f.Close)
	f.oidc.SetIssuer(f.URL)
	f.rotate(t, "k1")
	return f
}

func (f *fakeIssuer) serveOIDC(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.oidc.ServeHTTP(w, r)
}

func (f *fakeIssuer) override(path string, h http.HandlerFunc) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.overrides[path] = h
}

func (f *fakeIssuer) count(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[path]
}

func newKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func (f *fakeIssuer) rotate(t *testing.T, kid string) {
	key := newKey(t)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.key, f.kid = key, kid
	f.oidc.PublicKeys = []oidctest.PublicKey{{PublicKey: &key.PublicKey, KeyID: kid, Algorithm: "RS256"}}
}

func (f *fakeIssuer) claims() map[string]any {
	now := time.Now()
	return map[string]any{"iss": f.URL, "sub": "alice", "aud": "operator", "exp": now.Add(time.Hour).Unix(), "iat": now.Unix(), "scope": "temporal.read"}
}

func (f *fakeIssuer) sign(t *testing.T, claims map[string]any) string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	return oidctest.SignIDToken(f.key, f.kid, "RS256", marshal(t, claims))
}

func marshal(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

type logBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

var nop = http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})

func newHandler(a *config.Auth, next http.Handler) (http.Handler, *logBuffer) {
	logs := &logBuffer{}
	return RequireToken(a, false, slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})), next), logs
}

func request(ctx context.Context, h http.Handler, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/mcp", nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func serve(a *config.Auth, token string) (*httptest.ResponseRecorder, *auth.TokenInfo, string) {
	var info *auth.TokenInfo
	h, logs := newHandler(a, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		info = auth.TokenInfoFromContext(r.Context())
	}))
	w := request(context.Background(), h, token)
	return w, info, logs.String()
}

func setInterval(t *testing.T, v *time.Duration, d time.Duration) {
	old := *v
	*v = d
	t.Cleanup(func() { *v = old })
}

func authConfig(issuer string) *config.Auth {
	return &config.Auth{Resource: "https://mcp.example.com/mcp", Issuer: issuer, Audience: "operator", RequiredScopes: []string{"temporal.read"}}
}

func TestRequireToken(t *testing.T) {
	idp := newIssuer(t)
	a := authConfig(idp.URL)

	with := func(changes map[string]any) map[string]any {
		claims := idp.claims()
		for k, v := range changes {
			if v == nil {
				delete(claims, k)
			} else {
				claims[k] = v
			}
		}
		return claims
	}
	unsigned := func(header string, claims map[string]any) string {
		enc := base64.RawURLEncoding
		return enc.EncodeToString([]byte(header)) + "." + enc.EncodeToString([]byte(marshal(t, claims))) + "."
	}
	signRaw := func(format string) string {
		return oidctest.SignIDToken(idp.key, idp.kid, "RS256", fmt.Sprintf(format, idp.URL, time.Now().Add(time.Hour).Unix()))
	}

	tests := []struct {
		name, token, issuer, reason string
	}{
		{"not a JWT", "opaque-token", "", "malformed token"},
		{"no exp", idp.sign(t, with(map[string]any{"exp": nil})), idp.URL, "token has no exp claim"},
		{"no sub", idp.sign(t, with(map[string]any{"sub": nil})), idp.URL, "token has no sub claim"},
		{"another audience", idp.sign(t, with(map[string]any{"aud": "other-audience"})), idp.URL, `expected audience "operator"`},
		{"alg the key does not allow", oidctest.SignIDToken(idp.key, idp.kid, "PS256", marshal(t, with(nil))), idp.URL, "no signing key matches the token"},
		{"unknown issuer", idp.sign(t, with(map[string]any{"iss": "https://unknown.example/" + strings.Repeat("a", 100000)})), "", `unknown issuer "https://unknown.example/a`},
		{"alg HS256", oidctest.SignIDToken([]byte("0123456789abcdef0123456789abcdef"), "k1", "HS256", marshal(t, with(nil))), "", "unsupported signature algorithm"},
		{"long alg", unsigned(`{"alg":"`+strings.Repeat("A", 100000)+`","kid":"k1"}`, with(nil)), "", "unsupported signature algorithm"},
		{"duplicate sub", signRaw(`{"iss":%q,"aud":"operator","exp":%d,"sub":"alice","sub":"mallory"}`), "", "duplicate claim name"},
		{"sub with long s", signRaw(`{"iss":%q,"aud":"operator","exp":%d,"sub":"alice","ſub":"mallory"}`), "", `claim name differs only in case from "sub"`},
		{"aud in another case", signRaw(`{"iss":%q,"AUD":"operator","aud":"someone-else","exp":%d,"sub":"alice"}`), "", `claim name differs only in case from "aud"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w, info, logs := serve(a, tt.token)
			if w.Code != http.StatusUnauthorized || info != nil || w.Body.String() != "invalid token\n" {
				t.Errorf("status = %d, body %q; want 401 and %q", w.Code, w.Body, "invalid token\n")
			}
			if got, want := w.Header().Get("WWW-Authenticate"), `Bearer resource_metadata="https://mcp.example.com/.well-known/oauth-protected-resource/mcp", scope="temporal.read", error="invalid_token"`; got != want {
				t.Errorf("WWW-Authenticate = %q, want %q", got, want)
			}
			logged := `level=WARN msg="rejected access token" reason=`
			if tt.issuer != "" {
				logged = `level=WARN msg="rejected access token" issuer=` + tt.issuer + " reason="
			}
			if reason := strings.Trim(strconv.Quote(tt.reason), `"`); !strings.Contains(logs, logged) || !strings.Contains(logs, reason) {
				t.Errorf("log %q does not contain %q and %q", logs, logged, reason)
			}
			if len(logs) >= 1000 || tt.issuer == "" && strings.Contains(logs, "issuer=") {
				t.Errorf("log is %d bytes, want under 1000 and no unconfigured issuer: %.200q", len(logs), logs)
			}
		})
	}

	claims := idp.claims()
	claims["groups"] = []any{"ops"}
	w, info, _ := serve(a, idp.sign(t, claims))
	if w.Code != http.StatusOK || info == nil {
		t.Fatalf("status = %d, want 200; body %q", w.Code, w.Body)
	}
	var extra map[string]any
	if err := json.Unmarshal([]byte(marshal(t, claims)), &extra); err != nil {
		t.Fatal(err)
	}
	if exp, c := time.Unix(claims["exp"].(int64), 0), CallerFromTokenInfo(info); c.Issuer != idp.URL || c.Subject != "alice" || !info.Expiration.Equal(exp) || !reflect.DeepEqual(info.Extra, extra) {
		t.Errorf("token info = %+v, want caller %s alice, Expiration %v and Extra %#v", info, idp.URL, exp, extra)
	}
}

func TestDiscoversIssuerOnUse(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	h, logs := newHandler(authConfig("http://"+addr), nop)

	token := func(f *fakeIssuer) string {
		now := time.Now()
		return f.sign(t, map[string]any{"iss": "http://" + addr, "sub": "alice", "aud": "operator", "exp": now.Add(time.Hour).Unix(), "scope": "temporal.read"})
	}

	down := &fakeIssuer{}
	down.rotate(t, "k1")
	w := request(context.Background(), h, token(down))
	if w.Code != http.StatusInternalServerError || w.Body.String() != "cannot verify access tokens\n" {
		t.Errorf("issuer down: status = %d, body %q; want 500 and %q", w.Code, w.Body, "cannot verify access tokens\n")
	}
	if want := `level=ERROR msg="cannot verify access token" issuer=http://` + addr; !strings.Contains(logs.String(), want) {
		t.Errorf("log %q does not contain %q", logs, want)
	}

	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	up := newIssuerOn(t, ln)
	serveDiscovery := func(doc string) {
		up.override(discoveryPath, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, doc) })
	}
	serveDiscovery(discovery("http://"+addr, "http://"+addr+keysPath))
	if w := request(context.Background(), h, token(up)); w.Code != http.StatusInternalServerError || w.Body.String() != "cannot verify access tokens\n" {
		t.Errorf("within the retry interval: status = %d, body %q; want 500", w.Code, w.Body)
	}
	if n := up.count(discoveryPath); n != 0 {
		t.Errorf("discovery requests within the retry interval = %d, want 0", n)
	}

	setInterval(t, &discoveryRetryInterval, 0)
	if w := request(context.Background(), h, token(up)); w.Code != http.StatusOK {
		t.Errorf("issuer up: status = %d, want 200; body %q", w.Code, w.Body)
	}
	if n := up.count(discoveryPath); n != 1 {
		t.Errorf("discovery requests = %d, want 1", n)
	}

	t.Setenv("TOKEN_EXCHANGE_KEY", string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(newKey(t))})))
	exchange := TokenExchange(authConfig("http://"+addr), &config.TokenExchange{PrivateKey: config.Secret{Env: "TOKEN_EXCHANGE_KEY"}}, slog.New(slog.DiscardHandler))
	up.override("/token", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, `{"access_token":"temporal-token"}`) })
	caller := &Caller{AccessToken: token(up)}
	for _, doc := range []string{
		discovery("http://"+addr, "http://"+addr+keysPath),
		fmt.Sprintf(`{"issuer":%q,"jwks_uri":%q,"token_endpoint":"/token"}`, "http://"+addr, "http://"+addr+keysPath),
	} {
		serveDiscovery(doc)
		if _, err := exchange(context.Background(), caller); err == nil || !strings.Contains(err.Error(), "token_endpoint") {
			t.Errorf("discovery document %s: exchange error = %v, want one about its token_endpoint", doc, err)
		}
	}
	up.override(discoveryPath, nil)
	if got, err := exchange(context.Background(), caller); got != "temporal-token" || err != nil {
		t.Errorf("fixed discovery document: exchange = %q, %v; want %q", got, err, "temporal-token")
	}
}

func TestRequireTokenIssuerWithTrailingSlash(t *testing.T) {
	idp := newIssuer(t)
	idp.oidc.SetIssuer(idp.URL + "/")
	claims := idp.claims()
	claims["iss"] = idp.URL + "/"
	if w, _, logs := serve(authConfig(idp.URL+"/"), idp.sign(t, claims)); w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200; body %q, log %q", w.Code, w.Body, logs)
	}
	if n := idp.count(discoveryPath); n != 1 {
		t.Errorf("discovery requests = %d, want 1", n)
	}
}

func TestRequireTokenSharesDiscovery(t *testing.T) {
	blocked := newIssuer(t)
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)
	blocked.override(discoveryPath, func(w http.ResponseWriter, r *http.Request) {
		<-gate
		blocked.serveOIDC(w, r)
	})
	h, logs := newHandler(authConfig(blocked.URL), nop)

	const waiters = 5
	codes := make(chan int, waiters)
	for range waiters {
		token := blocked.sign(t, blocked.claims())
		go func() { codes <- request(context.Background(), h, token).Code }()
	}
	for deadline := time.Now().Add(5 * time.Second); blocked.count(discoveryPath) == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for discovery")
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan int, 1)
	token := blocked.sign(t, blocked.claims())
	go func() { cancelled <- request(ctx, h, token).Code }()
	cancel()
	select {
	case code := <-cancelled:
		if code != http.StatusInternalServerError {
			t.Errorf("cancelled request: status = %d, want 500", code)
		}
		if strings.Contains(logs.String(), "level=ERROR") {
			t.Errorf("log %q contains an error for the cancelled request", logs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled request still waiting on discovery")
	}

	release()
	for range waiters {
		if code := <-codes; code != http.StatusOK {
			t.Errorf("waiter: status = %d, want 200", code)
		}
	}
	if n := blocked.count(discoveryPath); n != 1 {
		t.Errorf("discovery requests = %d, want 1", n)
	}
}

func TestRequireTokenKeyRefresh(t *testing.T) {
	idp := newIssuer(t)
	h, logs := newHandler(authConfig(idp.URL), nop)
	k1 := idp.sign(t, idp.claims())
	expiredClaims := idp.claims()
	expiredClaims["exp"] = time.Now().Add(-time.Hour).Unix()
	expiredK1 := idp.sign(t, expiredClaims)
	claims, other := marshal(t, idp.claims()), newKey(t)
	forged, unknownKey := oidctest.SignIDToken(other, "k1", "RS256", claims), oidctest.SignIDToken(other, "unknown", "RS256", claims)
	check := func(name, token string, want, fetches int) {
		t.Helper()
		if w, n := request(context.Background(), h, token), idp.count(keysPath); w.Code != want || n != fetches {
			t.Errorf("%s: status = %d, JWKS requests = %d; want %d and %d", name, w.Code, n, want, fetches)
		}
	}

	check("first token", k1, http.StatusOK, 1)
	setInterval(t, &keyRefreshInterval, 0)
	check("cached key", k1, http.StatusOK, 1)
	check("bad signature", forged, http.StatusUnauthorized, 1)
	setInterval(t, &keyRefreshInterval, time.Hour)
	check("unknown key within the interval", unknownKey, http.StatusInternalServerError, 1)
	setInterval(t, &keyMaxAge, 0)
	check("keys past max age within the interval", k1, http.StatusOK, 1)
	if want := `level=WARN msg="cannot verify access token" issuer=` + idp.URL; !strings.Contains(logs.String(), want) || strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("log %q does not contain %q, or contains an error", logs, want)
	}

	idp.rotate(t, "k2")
	k2 := idp.sign(t, idp.claims())
	check("rotated key within the interval", k2, http.StatusInternalServerError, 1)
	setInterval(t, &keyRefreshInterval, 0)
	check("removed key", k1, http.StatusUnauthorized, 2)
	check("rotated key", k2, http.StatusOK, 3)
	check("unknown key", unknownKey, http.StatusUnauthorized, 4)
	setInterval(t, &keyRefreshInterval, time.Hour)
	check("expired token with a removed key within the interval", expiredK1, http.StatusUnauthorized, 4)
}

func TestRequireTokenKeyFetchFailure(t *testing.T) {
	idp := newIssuer(t)
	h, logs := newHandler(authConfig(idp.URL), nop)
	cached := idp.sign(t, idp.claims())
	if w := request(context.Background(), h, cached); w.Code != http.StatusOK {
		t.Fatalf("before the failure: status = %d, want 200; body %q", w.Code, w.Body)
	}
	idp.override(keysPath, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "jwks unavailable", http.StatusInternalServerError)
	})
	idp.rotate(t, "k2")
	for _, tt := range []struct {
		interval time.Duration
		level    string
	}{{0, "ERROR"}, {time.Hour, "WARN"}} {
		setInterval(t, &keyRefreshInterval, tt.interval)
		logged := len(logs.String())
		w := request(context.Background(), h, idp.sign(t, idp.claims()))
		if w.Code != http.StatusInternalServerError || w.Body.String() != "cannot verify access tokens\n" {
			t.Errorf("refresh interval %v: status = %d, body %q; want 500 and %q", tt.interval, w.Code, w.Body, "cannot verify access tokens\n")
		}
		if want := "level=" + tt.level + ` msg="cannot verify access token" issuer=` + idp.URL; !strings.Contains(logs.String()[logged:], want) {
			t.Errorf("refresh interval %v: log %q does not contain %q", tt.interval, logs.String()[logged:], want)
		}
	}
	if w := request(context.Background(), h, cached); w.Code != http.StatusOK {
		t.Errorf("cached key after the failure: status = %d, want 200; body %q", w.Code, w.Body)
	}
	if n, failures := idp.count(keysPath), strings.Count(logs.String(), `level=WARN msg="cannot fetch signing keys" issuer=`+idp.URL); n != 2 || failures != 1 {
		t.Errorf("JWKS requests = %d, logged fetch failures = %d; want 2 and 1", n, failures)
	}
}

func TestRequireTokenSkipsUnusableKeys(t *testing.T) {
	idp := newIssuer(t)
	k1, err := json.Marshal(jose.JSONWebKey{Key: &idp.key.PublicKey, KeyID: "k1", Algorithm: "RS256", Use: "sig"})
	if err != nil {
		t.Fatal(err)
	}
	var unusable []string
	for _, k := range []jose.JSONWebKey{{Algorithm: "RSA-OAEP"}, {Use: "enc"}} {
		k.Key, k.KeyID = &idp.key.PublicKey, "k1"
		b, err := json.Marshal(k)
		if err != nil {
			t.Fatal(err)
		}
		unusable = append(unusable, string(b))
	}
	unusable = append(unusable, `{"kty":"oct","kid":"k1","k":"c2VjcmV0"}`, `{"kty":"EC","crv":"secp256k1","kid":"k1","x":"`+strings.Repeat("A", 43)+`","y":"`+strings.Repeat("A", 43)+`"}`)
	for _, tt := range []struct {
		name string
		keys []string
		want int
	}{
		{"usable key among unusable ones", append(unusable, string(k1)), http.StatusOK},
		{"no usable key", unusable, http.StatusInternalServerError},
	} {
		set := `{"keys":[` + strings.Join(tt.keys, ",") + `]}`
		idp.override(keysPath, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, set)
		})
		if w, _, _ := serve(authConfig(idp.URL), idp.sign(t, idp.claims())); w.Code != tt.want {
			t.Errorf("%s: status = %d, want %d; body %q", tt.name, w.Code, tt.want, w.Body)
		}
	}
}

type handlerTransport struct{ http.Handler }

func (h handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestRequireTokenLimitsIssuerResponses(t *testing.T) {
	const remote = "https://idp.example"
	padding := strings.Repeat(" ", 1<<20)
	errorBody := strings.Repeat("x", 600)
	for _, tt := range []struct {
		name      string
		discovery func(idp *fakeIssuer) string
		keys      func(idp *fakeIssuer) string
		redirect  bool
	}{
		{name: "discovery over 1 MiB", discovery: func(idp *fakeIssuer) string { return discovery(remote, remote+keysPath) + padding }},
		{name: "key set over 1 MiB", keys: func(idp *fakeIssuer) string { return keySet(t, idp) + padding }},
		{name: "jwks_uri over http on a loopback host from a remote issuer", discovery: func(idp *fakeIssuer) string { return discovery(remote, "http://localhost/moved") }},
		{name: "key set from a remote issuer redirected over http to a loopback host", redirect: true},
		{name: "discovery names another issuer", discovery: func(idp *fakeIssuer) string { return discovery("https://other.example", remote+keysPath) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			idp := newIssuer(t)
			idp.oidc.SetIssuer(remote)
			old := httpClient.Transport
			httpClient.Transport = handlerTransport{idp.Config.Handler}
			t.Cleanup(func() { httpClient.Transport = old })
			for path, body := range map[string]func(*fakeIssuer) string{discoveryPath: tt.discovery, keysPath: tt.keys} {
				if body != nil {
					idp.override(path, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body(idp)) })
				}
			}
			if tt.redirect {
				idp.override(keysPath, func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "http://localhost/moved", http.StatusFound)
				})
			}
			idp.override("/moved", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, keySet(t, idp)) })
			claims := idp.claims()
			claims["iss"] = remote
			if w, _, logs := serve(authConfig(remote), idp.sign(t, claims)); w.Code != http.StatusInternalServerError {
				t.Errorf("status = %d, want 500; body %q, log %.300q", w.Code, w.Body, logs)
			}
			if n := idp.count("/moved"); n != 0 {
				t.Errorf("requests to the loopback host = %d, want 0", n)
			}
		})
	}

	for _, tt := range []struct {
		name, path, reason string
		respond            func(w http.ResponseWriter, idp *fakeIssuer)
	}{
		{name: "error body", path: discoveryPath, reason: "502 Bad Gateway", respond: func(w http.ResponseWriter, _ *fakeIssuer) { http.Error(w, errorBody, http.StatusBadGateway) }},
		{name: "long status line", path: discoveryPath, reason: "502 xxx", respond: func(w http.ResponseWriter, _ *fakeIssuer) {
			if conn, buf, err := http.NewResponseController(w).Hijack(); err == nil {
				defer conn.Close()
				fmt.Fprintf(buf, "HTTP/1.1 502 %s\r\n\r\n", strings.Repeat("x", 1<<20))
				buf.Flush()
			}
		}},
		{name: "long issuer", path: discoveryPath, respond: func(w http.ResponseWriter, idp *fakeIssuer) {
			io.WriteString(w, discovery("https://idp.example/"+errorBody, idp.URL+keysPath))
		}},
		{name: "long jwks_uri", path: discoveryPath, respond: func(w http.ResponseWriter, idp *fakeIssuer) {
			io.WriteString(w, discovery(idp.URL, idp.URL+"/"+errorBody))
		}},
		{name: "long kid and crv of malformed keys", path: keysPath, reason: "skipped signing key", respond: func(w http.ResponseWriter, _ *fakeIssuer) {
			io.WriteString(w, `{"keys":[{"kty":"RSA","kid":"`+errorBody+`"},{"kty":"EC","crv":"`+errorBody+`"}]}`)
		}},
		{name: "redirect to a long http URL", path: keysPath, reason: "https URL", respond: func(w http.ResponseWriter, _ *fakeIssuer) {
			w.Header().Set("Location", "http://idp.example/"+errorBody)
			w.WriteHeader(http.StatusFound)
		}},
		{name: "redirect to a long unparsable URL", path: keysPath, respond: func(w http.ResponseWriter, _ *fakeIssuer) {
			w.Header().Set("Location", "/%zz"+errorBody)
			w.WriteHeader(http.StatusFound)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			idp := newIssuer(t)
			idp.override(tt.path, func(w http.ResponseWriter, _ *http.Request) { tt.respond(w, idp) })
			w, _, logs := serve(authConfig(idp.URL), idp.sign(t, idp.claims()))
			if w.Code != http.StatusInternalServerError || strings.Contains(logs, strings.Repeat("x", 513)) || !strings.Contains(logs, tt.reason) {
				t.Errorf("status = %d, log %.1000q; want 500 and a log with %q and at most 512 bytes of each value from the issuer", w.Code, logs, tt.reason)
			}
		})
	}
}

func discovery(issuer, jwksURL string) string {
	return fmt.Sprintf(`{"issuer":%q,"jwks_uri":%q}`, issuer, jwksURL)
}

func keySet(t *testing.T, idp *fakeIssuer) string {
	idp.mu.Lock()
	defer idp.mu.Unlock()
	return marshal(t, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &idp.key.PublicKey, KeyID: idp.kid, Algorithm: "RS256", Use: "sig"}}})
}

func TestRequireTokenWithScopes(t *testing.T) {
	idp := newIssuer(t)
	a := authConfig(idp.URL)
	a.RequiredScopes = []string{"temporal.read", "temporal.list"}
	token := func(scopes map[string]any) string {
		claims := idp.claims()
		delete(claims, "scope")
		maps.Copy(claims, scopes)
		return idp.sign(t, claims)
	}
	tests := []struct {
		name   string
		scopes map[string]any
		want   int
	}{
		{"scope string", map[string]any{"scope": "openid temporal.list temporal.read"}, http.StatusOK},
		{"scp string", map[string]any{"scp": "temporal.read temporal.list"}, http.StatusOK},
		{"scope array", map[string]any{"scope": []any{"temporal.read", "temporal.list"}}, http.StatusOK},
		{"scope and scp together", map[string]any{"scope": "temporal.read", "scp": []any{"temporal.list"}}, http.StatusOK},
		{"no scope claim", nil, http.StatusForbidden},
		{"some of the scopes", map[string]any{"scope": "openid temporal.read"}, http.StatusForbidden},
		{"scopes differing only in case", map[string]any{"scp": "Temporal.Read temporal.LIST"}, http.StatusForbidden},
		{"scopes in a claim of another type", map[string]any{"scope": map[string]any{"temporal.read": true, "temporal.list": true}}, http.StatusForbidden},
		{"scope nested in an array", map[string]any{"scope": "temporal.read", "scp": []any{[]any{"temporal.list"}}}, http.StatusForbidden},
		{"scopes in one array element", map[string]any{"scp": []any{"temporal.read temporal.list"}}, http.StatusForbidden},
		{"scopes in another claim", map[string]any{"scopes": "temporal.read temporal.list"}, http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if w, info, _ := serve(a, token(tt.scopes)); w.Code != tt.want || (info != nil) != (tt.want == http.StatusOK) {
				t.Errorf("status = %d, token info %+v; want %d, and the token's info only with 200", w.Code, info, tt.want)
			}
		})
	}

	const challengePrefix = `Bearer resource_metadata="https://mcp.example.com/.well-known/oauth-protected-resource/mcp", scope=`
	for _, advertised := range []struct {
		scopesSupported []string
		scope           string
	}{
		{nil, `"temporal.read temporal.list"`},
		{[]string{"api://operator/temporal.read"}, `"api://operator/temporal.read"`},
	} {
		a.ScopesSupported = advertised.scopesSupported
		for _, tt := range []struct {
			name, token, body, challenge string
			want                         int
		}{
			{"no token", "", "no bearer token\n", challengePrefix + advertised.scope, http.StatusUnauthorized},
			{"invalid token", "opaque-token", "invalid token\n", challengePrefix + advertised.scope + `, error="invalid_token"`, http.StatusUnauthorized},
			{"missing scope", token(map[string]any{"scope": "temporal.read"}), "insufficient scope\n", challengePrefix + advertised.scope + `, error="insufficient_scope"`, http.StatusForbidden},
		} {
			w, _, logs := serve(a, tt.token)
			if got := w.Header().Get("WWW-Authenticate"); w.Code != tt.want || w.Body.String() != tt.body || got != tt.challenge {
				t.Errorf("scopes_supported %v, %s: status = %d, body %q, WWW-Authenticate = %q; want %d, %q and %q", advertised.scopesSupported, tt.name, w.Code, w.Body, got, tt.want, tt.body, tt.challenge)
			}
			if logged := `level=WARN msg="rejected access token" issuer=` + idp.URL + ` reason="token lacks required scope \"temporal.list\""`; tt.want == http.StatusForbidden && !strings.Contains(logs, logged) {
				t.Errorf("log %q does not contain %q", logs, logged)
			}
		}
	}
}

func TestRequireTokenClockSkew(t *testing.T) {
	idp := newIssuer(t)
	now := time.Now()
	tests := []struct {
		name, claim string
		at          time.Time
		want        int
		exchange    bool
	}{
		{"expired within leeway", "exp", now.Add(-30 * time.Second), http.StatusOK, false},
		{"expired beyond leeway", "exp", now.Add(-75 * time.Second), http.StatusUnauthorized, false},
		{"not yet valid within leeway", "nbf", now.Add(30 * time.Second), http.StatusOK, false},
		{"not yet valid beyond leeway", "nbf", now.Add(75 * time.Second), http.StatusUnauthorized, false},
		{"expired within leeway, with token exchange", "exp", now.Add(-30 * time.Second), http.StatusUnauthorized, true},
		{"not yet valid within leeway, with token exchange", "nbf", now.Add(30 * time.Second), http.StatusOK, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			claims := idp.claims()
			claims[tt.claim] = tt.at.Unix()
			h := RequireToken(authConfig(idp.URL), tt.exchange, slog.New(slog.DiscardHandler), nop)
			if w := request(context.Background(), h, idp.sign(t, claims)); w.Code != tt.want {
				t.Errorf("status = %d, want %d; body %q", w.Code, tt.want, w.Body)
			}
		})
	}
}

func TestMetadataPath(t *testing.T) {
	for resource, want := range map[string]string{
		"https://mcp.example.com":      "/.well-known/oauth-protected-resource",
		"https://mcp.example.com/":     "/.well-known/oauth-protected-resource",
		"https://mcp.example.com/mcp/": "/.well-known/oauth-protected-resource/mcp/",
	} {
		if got := MetadataPath(resource); got != want {
			t.Errorf("MetadataPath(%q) = %q, want %q", resource, got, want)
		}
	}
}

func TestMetadataHandler(t *testing.T) {
	tests := []struct {
		name string
		auth config.Auth
		want map[string]any
	}{
		{
			name: "defaults",
			auth: config.Auth{Resource: "https://mcp.example.com/mcp", Issuer: "https://idp.example/tenant", Audience: "x", RequiredScopes: []string{"temporal.read", "temporal.list"}},
			want: map[string]any{"resource": "https://mcp.example.com/mcp", "authorization_servers": []any{"https://idp.example/tenant"}, "scopes_supported": []any{"temporal.read", "temporal.list"}},
		},
		{
			name: "authorization server and scopes",
			auth: config.Auth{Resource: "https://mcp.example.com/mcp", Issuer: "https://idp.example/tenant", Audience: "x", RequiredScopes: []string{"temporal.read", "temporal.list"}, AuthorizationServer: "https://as.example", ScopesSupported: []string{"api://operator/temporal.read"}},
			want: map[string]any{"resource": "https://mcp.example.com/mcp", "authorization_servers": []any{"https://as.example"}, "scopes_supported": []any{"api://operator/temporal.read"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			MetadataHandler(&tt.auth).ServeHTTP(w, httptest.NewRequest(http.MethodGet, MetadataPath(tt.auth.Resource), nil))
			var got map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatalf("status %d, body %q: %v", w.Code, w.Body, err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("metadata = %#v, want %#v", got, tt.want)
			}
		})
	}
}

type panicOn string

func (p panicOn) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path == string(p) {
		panic("boom-value")
	}
	return http.DefaultTransport.RoundTrip(r)
}

func TestRequireTokenFetchPanic(t *testing.T) {
	idp := newIssuer(t)
	h, logs := newHandler(authConfig(idp.URL), nop)
	setInterval(t, &discoveryRetryInterval, 0)
	setInterval(t, &keyRefreshInterval, 0)
	client := httpClient
	t.Cleanup(func() { httpClient = client })
	for _, path := range []string{discoveryPath, keysPath} {
		httpClient = &http.Client{Transport: panicOn(path)}
		logged := len(logs.String())
		if w := request(context.Background(), h, idp.sign(t, idp.claims())); w.Code != http.StatusInternalServerError || w.Body.String() != "cannot verify access tokens\n" {
			t.Errorf("panic fetching %s: status = %d, body %q; want 500 and %q", path, w.Code, w.Body, "cannot verify access tokens\n")
		}
		if want := `level=ERROR msg="fetch from issuer panicked" issuer=` + idp.URL + ` error="panic: boom-value\ngoroutine `; !strings.Contains(logs.String()[logged:], want) {
			t.Errorf("panic fetching %s: log %q does not contain %q", path, logs.String()[logged:], want)
		}
	}
	httpClient = client
	if w := request(context.Background(), h, idp.sign(t, idp.claims())); w.Code != http.StatusOK {
		t.Errorf("after the panics: status = %d, want 200; body %q", w.Code, w.Body)
	}
	setInterval(t, &discoveryRetryInterval, time.Hour)
	setInterval(t, &keyRefreshInterval, time.Hour)
	for _, path := range []string{discoveryPath, keysPath} {
		h, _ := newHandler(authConfig(idp.URL), nop)
		httpClient = &http.Client{Transport: panicOn(path)}
		request(context.Background(), h, idp.sign(t, idp.claims()))
		httpClient = client
		fetches := idp.count(path)
		if w := request(context.Background(), h, idp.sign(t, idp.claims())); w.Code != http.StatusInternalServerError || idp.count(path) != fetches {
			t.Errorf("request within the retry interval after a panic fetching %s: status = %d, %d new fetches; want 500 and none", path, w.Code, idp.count(path)-fetches)
		}
	}
}

func TestSignIn(t *testing.T) {
	// The login file is in the user's config directory, which is under HOME.
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", "")
	path, err := loginPath()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	redirect := "http://" + addr + "/callback"
	ln.Close()

	// The authorization server issues access-N and refresh-N as the Nth token, refuses refresh tokens once
	// refuseRefresh is set, fails refresh grants with a long 503 page once failRefresh is set, and refuses authorization
	// codes once refuseCode is set.
	var (
		mu            sync.Mutex
		challenges    = map[string]string{}
		grants        []string
		issued        int
		refuseRefresh bool
		failRefresh   bool
		refuseCode    bool
	)
	as := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/authorize" {
			q := r.URL.Query()
			for k, v := range (url.Values{"client_id": {signInClientID}, "response_type": {"code"}, "redirect_uri": {redirect}, "scope": {"user offline_access"}, "audience": {temporalAudience}, "code_challenge_method": {"S256"}}) {
				if !reflect.DeepEqual(q[k], v) {
					t.Errorf("authorization URL %s = %q, want %q", k, q[k], v)
				}
			}
			code := fmt.Sprintf("code-%d", len(challenges)+1)
			challenges[code] = q.Get("code_challenge")
			http.Redirect(w, r, redirect+"?"+url.Values{"code": {code}, "state": {q.Get("state")}}.Encode(), http.StatusFound)
			return
		}
		if err := r.ParseForm(); err != nil || r.PostForm.Get("client_id") != signInClientID {
			t.Errorf("token request form = %v, %v; want client_id %s", r.PostForm, err, signInClientID)
		}
		f := r.PostForm
		grants = append(grants, f.Get("grant_type"))
		switch verifier := sha256.Sum256([]byte(f.Get("code_verifier"))); {
		case f.Get("grant_type") == "authorization_code" && (f.Get("redirect_uri") != redirect || base64.RawURLEncoding.EncodeToString(verifier[:]) != challenges[f.Get("code")]):
			t.Errorf("authorization code request %v does not match its authorization URL", f)
		case f.Get("grant_type") == "refresh_token" && f.Get("refresh_token") != fmt.Sprintf("refresh-%d", issued):
			t.Errorf("refresh token = %q, want the last one issued", f.Get("refresh_token"))
		case f.Get("grant_type") == "refresh_token" && failRefresh:
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusServiceUnavailable)
			io.WriteString(w, "<html>"+strings.Repeat("x", 2*maxLoggedChars)+"</html>")
			return
		case f.Get("grant_type") == "authorization_code" && refuseCode:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":"invalid_grant"}`)
			return
		case f.Get("grant_type") == "refresh_token" && refuseRefresh:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":"invalid_grant"}`)
			return
		}
		issued++
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"access_token":"access-%d","refresh_token":"refresh-%d","token_type":"Bearer","expires_in":3600}`, issued, issued)
	}))
	t.Cleanup(as.Close)

	// The browser follows the sign-in URL, which the authorization server redirects back to the server.
	var opened atomic.Int32
	pages := make(chan string, 1)
	browser := func(u string) error {
		opened.Add(1)
		go func() {
			resp, err := http.Get(u)
			if err != nil {
				pages <- err.Error()
				return
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			pages <- string(body)
		}()
		return nil
	}
	noBrowser := func(string) error {
		t.Error("opened a browser, want no sign-in")
		return nil
	}
	var stderr strings.Builder
	start := func(open func(string) error) *SignIn {
		s := NewSignIn(&stderr, slog.New(slog.DiscardHandler))
		s.conf.Endpoint.AuthURL, s.conf.Endpoint.TokenURL, s.conf.RedirectURL, s.open = as.URL+"/authorize", as.URL+"/oauth/token", redirect, open
		return s
	}
	saved := func() *oauth2.Token {
		var token *oauth2.Token
		data, err := os.ReadFile(path)
		if err == nil {
			err = json.Unmarshal(data, &token)
		}
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	expire := func() {
		token := saved()
		token.Expiry = time.Now().Add(-time.Second)
		if err := save(token); err != nil {
			t.Fatal(err)
		}
	}
	check := func(step string, s *SignIn, want string, wantGrants ...string) {
		t.Helper()
		if got, err := s.Token(t.Context()); got != want || err != nil {
			t.Errorf("%s: token = %q, %v; want %q", step, got, err, want)
		}
		if got := saved().AccessToken; got != want {
			t.Errorf("%s: saved access token = %q, want %q", step, got, want)
		}
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(grants, wantGrants) {
			t.Errorf("%s: token requests = %v, want %v", step, grants, wantGrants)
		}
	}

	// Concurrent first calls share one sign-in, which opens one page and saves the token for the user alone.
	first := start(browser)
	tokens := make([]string, 3)
	var wg sync.WaitGroup
	for i := range tokens {
		wg.Go(func() { tokens[i], _ = first.Token(t.Context()) })
	}
	wg.Wait()
	if want := []string{"access-1", "access-1", "access-1"}; !slices.Equal(tokens, want) {
		t.Errorf("first calls: tokens = %q, want %q", tokens, want)
	}
	check("first calls", first, "access-1", "authorization_code")
	if page := <-pages; opened.Load() != 1 || !strings.Contains(page, "Signed in to Temporal Cloud") {
		t.Errorf("first calls opened %d pages, the last showing %q; want 1 page that says the user is signed in", opened.Load(), page)
	}
	if !strings.Contains(stderr.String(), as.URL+"/authorize?") {
		t.Errorf("stderr = %q, want the sign-in URL", stderr.String())
	}
	for p, want := range map[string]os.FileMode{path: 0o600, filepath.Dir(path): 0o700} {
		if info, err := os.Stat(p); err != nil || info.Mode().Perm() != want {
			t.Errorf("%s: stat = %v, %v; want mode %v", p, info, err, want)
		}
	}

	check("fresh start", start(noBrowser), "access-1", "authorization_code")
	expire()
	check("expired access token", start(noBrowser), "access-2", "authorization_code", "refresh_token")

	// A refresh that fails without a refusal, such as one made offline, fails the call with a short error, keeps the
	// login and opens no page, and the next call refreshes again.
	expire()
	failRefresh = true
	transient := start(noBrowser)
	if _, err := transient.Token(t.Context()); err == nil || !strings.Contains(err.Error(), "call again to retry") || len(err.Error()) > maxLoggedChars || errors.As(err, new(SignInRefusedError)) {
		t.Errorf("failed refresh: token error = %v, want a retryable one of at most %d characters that says to call again", err, maxLoggedChars)
	}
	if got := saved().RefreshToken; got != "refresh-2" {
		t.Errorf("failed refresh: saved refresh token = %q, want refresh-2", got)
	}
	failRefresh = false
	check("refresh after a transient failure", transient, "access-3", "authorization_code", "refresh_token", "refresh_token", "refresh_token")

	expire()
	refuseRefresh = true
	check("refused refresh", start(browser), "access-4", "authorization_code", "refresh_token", "refresh_token", "refresh_token", "refresh_token", "authorization_code")
	<-pages

	// When the token endpoint refuses the code, the page says so, the login stays as it was, and the next call signs in again.
	before := saved().AccessToken
	expire()
	refuseCode = true
	refusedCode := start(browser)
	if _, err := refusedCode.Token(t.Context()); !errors.As(err, new(SignInRefusedError)) {
		t.Errorf("refused code: token error = %v, want a SignInRefusedError", err)
	}
	if page := <-pages; !strings.Contains(page, "Signing in to Temporal Cloud failed") || !strings.Contains(page, "call the tool again") {
		t.Errorf("refused code: page = %q, want one that says the sign-in failed and to call the tool again", page)
	}
	if got := saved().AccessToken; got != before {
		t.Errorf("refused code: saved access token = %q, want %q", got, before)
	}
	refuseCode = false
	check("sign-in after a refused code", refusedCode, "access-5", "authorization_code", "refresh_token", "refresh_token", "refresh_token", "refresh_token", "authorization_code", "refresh_token", "authorization_code", "refresh_token", "authorization_code")
	<-pages

	// Pages that return with another state, such as an earlier sign-in's, get an error page and leave the sign-in
	// waiting for its own page, and their codes go unused.
	expire()
	stale := start(func(u string) error {
		for _, q := range []string{"code=code-1&state=earlier", "code=code-1", "error=access_denied&state=earlier"} {
			resp, err := http.Get(redirect + "?" + q)
			if err != nil {
				t.Error(err)
				continue
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "earlier sign-in") {
				t.Errorf("page that returns with %s: %s %q, want %d and a page about an earlier sign-in", q, resp.Status, body, http.StatusBadRequest)
			}
		}
		return browser(u)
	})
	check("stale pages", stale, "access-6", "authorization_code", "refresh_token", "refresh_token", "refresh_token", "refresh_token", "authorization_code", "refresh_token", "authorization_code", "refresh_token", "authorization_code", "refresh_token", "authorization_code")
	<-pages

	// While another program holds the port that the sign-in page returns to, the call fails, and the next one starts over.
	expire()
	held, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	blocked := start(browser)
	if _, err := blocked.Token(t.Context()); err == nil || !strings.Contains(err.Error(), "another temporal-mcp that is signing in") || errors.As(err, new(SignInRefusedError)) {
		t.Errorf("port held: token error = %v, want a retryable one that says another program may be using the port", err)
	}
	held.Close()
	check("port freed", blocked, "access-7", "authorization_code", "refresh_token", "refresh_token", "refresh_token", "refresh_token", "authorization_code", "refresh_token", "authorization_code", "refresh_token", "authorization_code", "refresh_token", "authorization_code", "refresh_token", "refresh_token", "authorization_code")
	if opened.Load() != 6 {
		t.Errorf("pages opened = %d, want 6", opened.Load())
	}

	// A return with this sign-in's state and an error fails the call, with a retryable error for RFC 6749's passing
	// failures, such as temporarily_unavailable, and with a refusal otherwise, such as when the user declines.
	<-pages
	expire()
	var pageError string
	declined := start(func(u string) error {
		au, err := url.Parse(u)
		if err != nil {
			return err
		}
		return browser(redirect + "?" + url.Values{"error": {pageError}, "state": {au.Query().Get("state")}}.Encode())
	})
	for _, pageError = range []string{"temporarily_unavailable", "access_denied"} {
		_, err := declined.Token(t.Context())
		if err == nil || errors.As(err, new(SignInRefusedError)) != (pageError == "access_denied") || !strings.Contains(err.Error(), pageError) {
			t.Errorf("page error %s: token error = %v, want one that gives the page's error, a SignInRefusedError only for access_denied", pageError, err)
		}
		if page := <-pages; !strings.Contains(page, "Signing in to Temporal Cloud failed") {
			t.Errorf("page error %s: page = %q, want one that says the sign-in failed", pageError, page)
		}
	}

	// When the login cannot be saved, here because temporalio in the config directory is a file, the server keeps the
	// login in memory and refreshes it from there, opening no page.
	refuseRefresh = false
	t.Setenv("HOME", t.TempDir())
	unusable, err := loginPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(filepath.Dir(unusable)), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Dir(unusable), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	unsaved := start(browser)
	if got, err := unsaved.Token(t.Context()); got != "access-8" || err != nil {
		t.Errorf("unsaved sign-in: token = %q, %v; want access-8", got, err)
	}
	<-pages
	pagesBefore := opened.Load()
	unsaved.mu.Lock()
	unsaved.token.Expiry = time.Now().Add(-time.Second)
	unsaved.mu.Unlock()
	if got, err := unsaved.Token(t.Context()); got != "access-9" || err != nil || opened.Load() != pagesBefore {
		t.Errorf("unsaved login expired: token = %q, %v, new pages %d; want access-9 from a refresh and no new page", got, err, opened.Load()-pagesBefore)
	}

	// When the saved login is older than the one in memory, the server refreshes the one in memory.
	t.Setenv("HOME", home)
	if err := save(&oauth2.Token{AccessToken: "access-1", RefreshToken: "refresh-1", TokenType: "Bearer", Expiry: time.Now().Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
	unsaved.mu.Lock()
	unsaved.token.Expiry = time.Now().Add(-time.Second)
	unsaved.mu.Unlock()
	if got, err := unsaved.Token(t.Context()); got != "access-10" || err != nil || opened.Load() != pagesBefore {
		t.Errorf("older saved login: token = %q, %v, new pages %d; want access-10 from a refresh and no new page", got, err, opened.Load()-pagesBefore)
	}
	if got := saved().AccessToken; got != "access-10" {
		t.Errorf("older saved login: saved access token = %q, want access-10", got)
	}
}
