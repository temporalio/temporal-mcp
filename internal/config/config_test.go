package config

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const validTargets = `
targets:
  - name: prod
    aliases: [production]
    description: Production.
    address: prod.example.tmprl.cloud:7233
    namespace: prod.abc12
`

// validSettings sets settings that config files of both kinds have, which parse from testdata as wantSettings.
const validSettings = `listen: 127.0.0.1:8080
shutdown_timeout: 25s
codecs:
  payments:
    endpoint: http://{namespace}.codec.internal
    allow_plain_http: true
    authorization_header: {env: CODEC_AUTHORIZATION}
  local:
    endpoint: http://localhost:8081/{namespace}
  secure:
    endpoint: https://codec.example.com/{namespace}
    allow_plain_http: true
    authorization_header: {file: codec-authorization}
listen_tls: {cert_file: tls.crt, key_file: /etc/temporal-mcp/tls.key}
audit_log_file: audit.log
error_log_file: error.log
`

// orderWorkflows are the workflows of a target or namespace, which parse from testdata as wantOrderWorkflows.
const orderWorkflows = `    workflows:
      - type: OrderBackfillWorkflow
        task_queue: orders
        description: Re-runs fulfillment for a list of order IDs.
        input_schema: [{type: object, required: [order_ids], properties: {order_ids: {type: array, items: {type: string}}}}]
      - {type: OrderWorkflow, task_queue: orders}
      - {type: OrderReportWorkflow, task_queue: reports, input_schema: [{type: string, format: date, default: 2026-01-01}]}
      - file: workflow.yaml
`

var (
	wantSettings = Settings{
		Listen:          "127.0.0.1:8080",
		ListenTLS:       &Certificate{CertFile: "testdata/tls.crt", KeyFile: "/etc/temporal-mcp/tls.key"},
		ShutdownTimeout: 25 * time.Second,
		Codecs: map[string]Codec{
			"payments": {
				Endpoint:            "http://{namespace}.codec.internal",
				AllowPlainHTTP:      true,
				AuthorizationHeader: &Secret{Env: "CODEC_AUTHORIZATION"},
			},
			"local":  {Endpoint: "http://localhost:8081/{namespace}"},
			"secure": {Endpoint: "https://codec.example.com/{namespace}", AllowPlainHTTP: true, AuthorizationHeader: &Secret{File: "testdata/codec-authorization"}},
		},
		AuditLogFile: "testdata/audit.log",
		ErrorLogFile: "testdata/error.log",
	}
	wantOrderWorkflows = TargetSettings{Workflows: []Workflow{{
		Type:        "OrderBackfillWorkflow",
		TaskQueue:   "orders",
		Description: "Re-runs fulfillment for a list of order IDs.",
		InputSchema: []any{map[string]any{"type": "object", "required": []any{"order_ids"}, "properties": map[string]any{"order_ids": map[string]any{"type": "array", "items": map[string]any{"type": "string"}}}}},
	}, {
		Type:      "OrderWorkflow",
		TaskQueue: "orders",
	}, {
		Type:        "OrderReportWorkflow",
		TaskQueue:   "reports",
		InputSchema: []any{map[string]any{"type": "string", "format": "date", "default": "2026-01-01"}},
	}, {
		File:        "testdata/workflow.yaml",
		Type:        "OrderRefundWorkflow",
		TaskQueue:   "orders",
		InputSchema: []any{map[string]any{"type": "string", "format": "date", "default": "2026-01-01"}},
	}}}
)

func TestParseValid(t *testing.T) {
	cfg, err := Parse([]byte(validSettings+validTargets+`
  - {name: staging, description: Staging., address: "staging:7233", tls_server_name: staging.example.com, namespace: staging, tls: {cert_file: staging.crt, key_file: staging.key}, payload_handling: decode, codec: payments, payload_redaction_server: https://redact.example.com/v1/redact}
  - {name: dev, description: Dev., address: "dev:7233", tls_server_name: dev.example.com, namespace: dev, api_key: {file: dev.key}, codec: payments}
  - name: orders
    description: Orders.
    address: orders:7233
    namespace: orders
`+orderWorkflows), "testdata")
	if err != nil {
		t.Fatal(err)
	}
	want := &Config{
		Settings: wantSettings,
		Targets: []Target{{
			Name:           "prod",
			TargetSettings: TargetSettings{Aliases: []string{"production"}},
			Description:    "Production.",
			Address:        "prod.example.tmprl.cloud:7233",
			Namespace:      "prod.abc12",
		}, {
			Name:           "staging",
			Description:    "Staging.",
			Address:        "staging:7233",
			TLSServerName:  "staging.example.com",
			Namespace:      "staging",
			TLS:            &Certificate{CertFile: "testdata/staging.crt", KeyFile: "testdata/staging.key"},
			TargetSettings: TargetSettings{PayloadHandling: PayloadDecode, Codec: "payments", PayloadRedactionServer: "https://redact.example.com/v1/redact"},
		}, {
			Name:           "dev",
			Description:    "Dev.",
			Address:        "dev:7233",
			TLSServerName:  "dev.example.com",
			Namespace:      "dev",
			APIKey:         &Secret{File: "testdata/dev.key"},
			TargetSettings: TargetSettings{Codec: "payments"},
		}, {
			Name:           "orders",
			Description:    "Orders.",
			Address:        "orders:7233",
			Namespace:      "orders",
			TargetSettings: wantOrderWorkflows,
		}},
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Errorf("Parse = %+v, want %+v", cfg, want)
	}
}

func TestParseTokenExchange(t *testing.T) {
	cfg, err := Parse([]byte(validSettings+`token_exchange:
  resource: https://mcp.example.com/mcp
  required_scopes: [temporal.read]
  client_id: client
  private_key: {file: client.key}
namespaces:
  prod.abc12: {aliases: [production], address: vpce-1.example.com:7233}
  staging.abc12: {payload_handling: decode, codec: payments}
  orders.abc12:
`+orderWorkflows), "testdata")
	if err != nil {
		t.Fatal(err)
	}
	want := &Config{
		Settings: wantSettings,
		Targets: []Target{
			{Name: "orders.abc12", Namespace: "orders.abc12", TargetSettings: wantOrderWorkflows},
			{Name: "prod.abc12", Address: "vpce-1.example.com:7233", Namespace: "prod.abc12", TargetSettings: TargetSettings{Aliases: []string{"production"}}},
			{Name: "staging.abc12", Namespace: "staging.abc12", TargetSettings: TargetSettings{PayloadHandling: PayloadDecode, Codec: "payments"}},
		},
		Auth: &Auth{Resource: "https://mcp.example.com/mcp", Issuer: "https://login.tmprl.cloud/", Audience: "https://mcp.example.com/mcp", RequiredScopes: []string{"temporal.read"}},
		TokenExchange: &TokenExchange{
			Resource:       "https://mcp.example.com/mcp",
			RequiredScopes: []string{"temporal.read"},
			ClientID:       "client",
			PrivateKey:     Secret{File: "testdata/client.key"},
		},
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Errorf("Parse = %+v, want %+v", cfg, want)
	}
}

const validAuthorization = `
authorization:
  profiles:
    oncall: {tools: [get_workflows], targets: [prod]}
    refunds: {tools: [start_workflow], workflows: [OrderRefundWorkflow], targets: [prod]}
  rules:
    - {claim_name: "cognito:groups", claim_value: oncall, profile: oncall}
`

func TestParseLoopbackListen(t *testing.T) {
	for _, listen := range []string{"127.0.0.1:8080", "127.0.0.2:8080", "[::1]:8080", "127.0.0.1:0"} {
		if _, err := Parse([]byte("listen: \""+listen+"\"\n"+validTargets), ""); err != nil {
			t.Errorf("listen %s: %v", listen, err)
		}
	}
}

func TestParseTargetAddress(t *testing.T) {
	for _, address := range []string{"localhost:1", "localhost:65535", "dns:///prod.example.tmprl.cloud:7233"} {
		data := "listen: 127.0.0.1:8080\ntargets:\n  - {name: a, description: x, address: \"" + address + "\", namespace: a}\n"
		if _, err := Parse([]byte(data), ""); err != nil {
			t.Errorf("address %s: %v", address, err)
		}
	}
}

func TestParseAuth(t *testing.T) {
	for _, u := range []string{"https://mcp.example.com/mcp", "http://LOCALHOST:8180/", "http://[::1]:8080"} {
		data := "listen: 0.0.0.0:8080\n" + validTargets + "    workflows: [{file: workflow.json}]\nauth:\n  resource: \"" + u + "\"\n  issuer: \"" + u + "\"\n  audience: a\n  required_scopes: [Temporal.Read]\n  scopes_supported: [openid, \"api://operator/Temporal.Read\"]\n  authorization_server: \"" + u + "\"\n" + validAuthorization
		if _, err := Parse([]byte(data), "testdata"); err != nil {
			t.Errorf("%s: %v", u, err)
		}
	}
}

func TestParseStdio(t *testing.T) {
	const auth = "auth:\n  resource: https://mcp.example.com/mcp\n  issuer: https://idp.example.com\n  audience: a\n"
	for _, tt := range []struct {
		name, yaml string
		want       []string
	}{
		{"targets only", validTargets, nil},
		{"workflows", validTargets + "    workflows: [{type: W, task_queue: q}]\n", nil},
		{"shutdown timeout", "shutdown_timeout: 500ms\n" + validTargets, nil},
		{"negative shutdown timeout", "shutdown_timeout: -1s\n" + validTargets, []string{"shutdown_timeout: -1s is negative"}},
		{"listen", "listen: 127.0.0.1:8080\n" + validTargets, []string{"listen: not allowed with --stdio"}},
		{"empty listen", "listen: \"\"\n" + validTargets, []string{"listen: not allowed with --stdio"}},
		{"listen_tls", "listen_tls: {cert_file: a.crt, key_file: a.key}\n" + validTargets, []string{"listen_tls: not allowed with --stdio"}},
		{"auth", auth + validTargets, []string{"auth: not allowed with --stdio"}},
		{"empty auth", "auth:\n" + validTargets, []string{"auth: not allowed with --stdio"}},
		{"authorization", validTargets + validAuthorization, []string{"authorization: not allowed with --stdio"}},
		{"codec authorization header with no value", validTargets + "codecs:\n  c:\n    endpoint: https://codec.example.com\n    authorization_header:\n", []string{`codecs: "c": authorization_header: exactly one of env or file is required`}},
		{"token exchange with no value", "token_exchange:\n", nil},
		{"token exchange with namespaces", "shutdown_timeout: 500ms\ntoken_exchange: {}\nnamespaces:\n  prod.abc12:\n    aliases: [production]\n    address: vpce-1.example.com:7233\n" + orderWorkflows, nil},
		{"token exchange with exchange and HTTP keys", "listen: 127.0.0.1:8080\ntoken_exchange: {resource: https://mcp.example.com/mcp, required_scopes: [s], client_id: c, private_key: {file: k}}\n" +
			"codecs:\n  c:\n    endpoint: https://codec.example.com\n    passthrough_headers: [{name: X-Tenant-Id}]\n", []string{
			`listen, token_exchange: resource, token_exchange: required_scopes, token_exchange: client_id, token_exchange: private_key, codecs: "c": passthrough_headers: not allowed with --stdio`,
		}},
		{"token exchange with an empty exchange key and a bad namespace", "token_exchange: {client_id: }\nnamespaces:\n  payments-prod: {}\n", []string{
			"token_exchange: client_id: not allowed with --stdio",
			`namespaces: "payments-prod": not a namespace ID`,
		}},
		{"codec passthrough headers", validTargets + "codecs:\n  c:\n    endpoint: https://codec.example.com\n    passthrough_headers: [{name: X-Tenant-Id}]\n", []string{`codecs: "c": passthrough_headers: not allowed with --stdio`}},
		{"every key and a bad target", "listen: 127.0.0.1:8080\nlisten_tls:\ntargets:\n  - {name: a}\n" + auth + validAuthorization, []string{
			"listen, listen_tls, auth, authorization: not allowed with --stdio",
			"targets[0]: address is required",
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseStdio([]byte(tt.yaml), "testdata")
			if tt.want == nil {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil {
				t.Fatal("want an error")
			}
			if !strings.HasPrefix(err.Error(), tt.want[0]) {
				t.Errorf("error %q does not start with %q", err, tt.want[0])
			}
			for _, want := range tt.want[1:] {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

func TestParseNamesDifferingOnlyByCase(t *testing.T) {
	data := "listen: 127.0.0.1:8080\ntargets:\n" +
		"  - {name: Prod, description: x, address: a:7233, namespace: a}\n" +
		"  - {name: prod, description: x, address: b:7233, namespace: b}\n"
	if _, err := Parse([]byte(data), ""); err != nil {
		t.Fatal(err)
	}
}

func TestParseAPIKey(t *testing.T) {
	data := "listen: 127.0.0.1:8080\ntargets:\n" +
		"  - {name: a, description: x, address: a:7233, namespace: a, api_key: {env: A_KEY}}\n" +
		"  - {name: b, description: x, address: b:7233, namespace: b, api_key: {file: /keys/b}}\n"
	cfg, err := Parse([]byte(data), "")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := []*Secret{cfg.Targets[0].APIKey, cfg.Targets[1].APIKey}, []*Secret{{Env: "A_KEY"}, {File: "/keys/b"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("api keys = %+v, want %+v", got, want)
	}
}

func TestSecretRead(t *testing.T) {
	t.Setenv("TEMPORAL_MCP_TEST_SECRET", " env-secret\n")
	path := filepath.Join(t.TempDir(), "secret")
	env, file := (&Secret{Env: "TEMPORAL_MCP_TEST_SECRET"}).Read, (&Secret{File: path}).Read
	if _, err := file(); err == nil {
		t.Error("a missing file: want an error")
	}
	for _, tt := range []struct {
		read        func() (string, error)
		write, want string
	}{
		{env, "", "env-secret"},
		{file, "file-secret-1\n", "file-secret-1"},
		{file, "file-secret-2\n", "file-secret-2"},
	} {
		if tt.write != "" {
			if err := os.WriteFile(path, []byte(tt.write), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := tt.read(); err != nil || got != tt.want {
			t.Errorf("secret = %q, %v; want %q", got, err, tt.want)
		}
	}
	t.Setenv("TEMPORAL_MCP_TEST_SECRET", "changed")
	if got, err := env(); err != nil || got != "changed" {
		t.Errorf("secret after the environment variable changed = %q, %v; want %q", got, err, "changed")
	}
	if err := os.WriteFile(path, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := file(); err == nil {
		t.Error("an empty file: want an error")
	}
	t.Setenv("TEMPORAL_MCP_TEST_SECRET", " \n")
	if _, err := env(); err == nil {
		t.Error("an empty environment variable: want an error")
	}
}

func TestCheckSecrets(t *testing.T) {
	dir := t.TempDir()
	missing, empty, valid := filepath.Join(dir, "missing"), filepath.Join(dir, "empty"), filepath.Join(dir, "valid")
	for path, data := range map[string]string{empty: " \n", valid: "secret\n"} {
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("TEMPORAL_MCP_TEST_SECRET", "secret")
	t.Setenv("TEMPORAL_MCP_TEST_UNSET_SECRET", "")
	os.Unsetenv("TEMPORAL_MCP_TEST_UNSET_SECRET")
	cfg := &Config{
		Targets: []Target{
			{Name: "a", APIKey: &Secret{File: missing}},
			{Name: "b", APIKey: &Secret{Env: "TEMPORAL_MCP_TEST_UNSET_SECRET"}},
			{Name: "c", APIKey: &Secret{File: valid}},
			{Name: "d", APIKey: &Secret{Env: "TEMPORAL_MCP_TEST_SECRET"}},
			{Name: "e"},
		},
		Codecs: map[string]Codec{
			"empty": {AuthorizationHeader: &Secret{File: empty}},
			"none":  {},
			"valid": {AuthorizationHeader: &Secret{File: valid}},
		},
		Auth:          &Auth{},
		TokenExchange: &TokenExchange{PrivateKey: Secret{File: valid}},
	}
	want := "targets[0]: api_key: open " + missing + ": no such file or directory\n" +
		"targets[1]: api_key: environment variable TEMPORAL_MCP_TEST_UNSET_SECRET is unset or empty\n" +
		`codecs: "empty": authorization_header: ` + empty + " is empty\n" +
		"token_exchange: private_key: not a PEM RSA private key"
	if err := cfg.CheckSecrets(); err == nil || err.Error() != want {
		t.Errorf("CheckSecrets = %v, want %q", err, want)
	}

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pkcs1 := filepath.Join(dir, "client.key")
	if err := os.WriteFile(pkcs1, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Targets = cfg.Targets[2:]
	delete(cfg.Codecs, "empty")
	cfg.TokenExchange.PrivateKey.File = pkcs1
	if err := cfg.CheckSecrets(); err != nil {
		t.Errorf("CheckSecrets of readable secrets = %v, want no error", err)
	}
	if err := (&Config{TokenExchange: &TokenExchange{}}).CheckSecrets(); err != nil {
		t.Errorf("CheckSecrets of a --stdio token exchange config = %v, want no error", err)
	}
}

func TestLookup(t *testing.T) {
	cfg := &Config{Targets: []Target{
		{Name: "Prod", TargetSettings: TargetSettings{Aliases: []string{"production"}}},
		{Name: "prod"},
	}}
	tests := []struct {
		name string
		want string
	}{
		{"Prod", "Prod"},
		{"prod", "prod"},
		{"production", "Prod"},
		{"PRODUCTION", "Prod"},
		{"PROD", ""},
		{"staging", ""},
	}
	for _, tt := range tests {
		got, ok := cfg.Lookup(tt.name)
		if tt.want == "" {
			if ok {
				t.Errorf("Lookup(%q) = %q, want no target", tt.name, got.Name)
			}
			continue
		}
		if !ok || got.Name != tt.want {
			t.Errorf("Lookup(%q) = %v, %v, want %q", tt.name, got, ok, tt.want)
		}
	}
}

// An invalidConfig is a config file that Parse rejects with an error that contains each of want.
type invalidConfig struct {
	name, yaml string
	want       []string
}

// parseInvalid checks that Parse rejects each config.
func parseInvalid(t *testing.T, configs []invalidConfig) {
	for _, tt := range configs {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml), "testdata")
			if err == nil {
				t.Fatal("want an error")
			}
			for _, want := range tt.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

func TestParseInvalid(t *testing.T) {
	parseInvalid(t, []invalidConfig{
		{
			name: "empty",
			yaml: "",
			want: []string{"config is empty"},
		},
		{
			name: "more than one document",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "---\nlisten: 0.0.0.0:8080\n",
			want: []string{"config must contain exactly one YAML document"},
		},
		{
			name: "unknown top-level field",
			yaml: "listen: 127.0.0.1:8080\nport: 8080\n" + validTargets,
			want: []string{"field port not found"},
		},
		{
			name: "unknown target field",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - name: a\n    address: a:7233\n    namespace: a\n    bogus: true\n",
			want: []string{"field bogus not found"},
		},
		{
			name: "missing listen",
			yaml: validTargets,
			want: []string{"listen is required"},
		},
		{
			name: "negative shutdown timeout",
			yaml: "listen: 127.0.0.1:8080\nshutdown_timeout: -1s\n" + validTargets,
			want: []string{"shutdown_timeout: -1s is negative"},
		},
		{
			name: "shutdown timeout without a unit",
			yaml: "listen: 127.0.0.1:8080\nshutdown_timeout: 8\n" + validTargets,
			want: []string{"cannot unmarshal !!int `8` into time.Duration"},
		},
		{
			name: "listen on all interfaces",
			yaml: "listen: :8080\n" + validTargets,
			want: []string{`host "" must be a loopback IP address`},
		},
		{
			name: "listen on non-loopback IP",
			yaml: "listen: 0.0.0.0:8080\n" + validTargets,
			want: []string{`host "0.0.0.0" must be a loopback IP address`},
		},
		{
			name: "listen on hostname",
			yaml: "listen: localhost:8080\n" + validTargets,
			want: []string{`host "localhost" must be a loopback IP address`},
		},
		{
			name: "listen without port",
			yaml: "listen: 127.0.0.1\n" + validTargets,
			want: []string{"listen: address 127.0.0.1: missing port"},
		},
		{
			name: "listen_tls without key_file",
			yaml: "listen: 127.0.0.1:8080\nlisten_tls: {cert_file: /etc/temporal-mcp/tls.crt}\n" + validTargets,
			want: []string{"listen_tls: cert_file and key_file are both required"},
		},
		{
			name: "listen_tls with no value",
			yaml: "listen: 127.0.0.1:8080\nlisten_tls:\n" + validTargets,
			want: []string{"listen_tls: cert_file and key_file are both required"},
		},
		{
			name: "no targets key",
			yaml: "listen: 127.0.0.1:8080\n",
			want: []string{"at least one target is required"},
		},
		{
			name: "empty targets",
			yaml: "listen: 127.0.0.1:8080\ntargets: []\n",
			want: []string{"at least one target is required"},
		},
		{
			name: "missing required target fields",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - {}\n",
			want: []string{
				"targets[0]: name is required",
				"targets[0]: description is required",
				"targets[0]: address is required",
				"targets[0]: namespace is required",
			},
		},
		{
			name: "whitespace-only required target fields",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - {name: \" \", description: \"\\t\", address: \" \", namespace: \"  \"}\n",
			want: []string{"targets[0]: name is required", "targets[0]: description is required", "targets[0]: address is required", "targets[0]: namespace is required"},
		},
		{
			name: "address without a host or port",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: localhost, namespace: a}\n" +
				"  - {name: b, description: x, address: \":7233\", namespace: b}\n" +
				"  - {name: c, description: x, address: \"c:\", namespace: c}\n" +
				"  - {name: d, description: x, address: \"dns:///localhost\", namespace: d}\n",
			want: []string{
				`targets[0]: address: address localhost: missing port in address; it must be host:port, with a host and a port from 1 to 65535`,
				`targets[1]: address: ":7233" must be host:port, with a host and a port from 1 to 65535`,
				`targets[2]: address: "c:" must be host:port, with a host and a port from 1 to 65535`,
				`targets[3]: address: address localhost: missing port in address; it must be host:port, with a host and a port from 1 to 65535`,
			},
		},
		{
			name: "address with a port that is not a number from 1 to 65535, or a scheme other than dns:///",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: \"localhost:abc\", namespace: a}\n" +
				"  - {name: b, description: x, address: \"localhost:0\", namespace: b}\n" +
				"  - {name: c, description: x, address: \"localhost:99999\", namespace: c}\n" +
				"  - {name: d, description: x, address: \"https://host\", namespace: d}\n",
			want: []string{
				`targets[0]: address: "localhost:abc" must be host:port, with a host and a port from 1 to 65535`,
				`targets[1]: address: "localhost:0" must be host:port, with a host and a port from 1 to 65535`,
				`targets[2]: address: "localhost:99999" must be host:port, with a host and a port from 1 to 65535`,
				`targets[3]: address: "https://host" must be host:port, with a host and a port from 1 to 65535`,
			},
		},
		{
			name: "whitespace-only alias",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - name: a\n    aliases: [' ']\n    description: x\n    address: a:7233\n    namespace: a\n",
			want: []string{"targets[0]: aliases[0] is empty"},
		},
		{
			name: "empty alias",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - name: a\n    aliases: ['']\n    description: x\n    address: a:7233\n    namespace: a\n",
			want: []string{"targets[0]: aliases[0] is empty"},
		},
		{
			name: "duplicate names",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, namespace: a}\n" +
				"  - {name: a, description: x, address: b:7233, namespace: b}\n",
			want: []string{`targets[1]: name "a" conflicts with the name of targets[0]`},
		},
		{
			name: "aliases differing only by case",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, aliases: [x], description: x, address: a:7233, namespace: a}\n" +
				"  - {name: b, aliases: [X], description: x, address: b:7233, namespace: b}\n",
			want: []string{`targets[1]: alias "X" conflicts with alias "x" of targets[0]; aliases are case-insensitive`},
		},
		{
			name: "duplicate aliases on one target",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, aliases: [x, x], description: x, address: a:7233, namespace: a}\n",
			want: []string{`targets[0]: alias "x" conflicts with alias "x" of this target; aliases are case-insensitive`},
		},
		{
			name: "alias matches another target's name ignoring case",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, namespace: a}\n" +
				"  - {name: b, aliases: [A], description: x, address: b:7233, namespace: b}\n",
			want: []string{`targets[1]: alias "A" conflicts with name "a" of targets[0]; aliases are case-insensitive`},
		},
		{
			name: "alias matches a later target's name",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, aliases: [b], description: x, address: a:7233, namespace: a}\n" +
				"  - {name: b, description: x, address: b:7233, namespace: b}\n",
			want: []string{`targets[0]: alias "b" conflicts with name "b" of targets[1]; aliases are case-insensitive`},
		},
		{
			name: "alias repeats its own target's name",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, aliases: [a], description: x, address: a:7233, namespace: a}\n",
			want: []string{`targets[0]: alias "a" conflicts with name "a" of this target; aliases are case-insensitive`},
		},
		{
			name: "alias repeats its own target's name in another case",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: Prod, aliases: [prod], description: x, address: a:7233, namespace: a}\n",
			want: []string{`targets[0]: alias "prod" conflicts with name "Prod" of this target; aliases are case-insensitive`},
		},
		{
			name: "api key with env and file",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, namespace: a, api_key: {env: A_KEY, file: /keys/a}}\n",
			want: []string{"targets[0]: api_key: exactly one of env or file is required"},
		},
		{
			name: "api key without env or file",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, namespace: a, api_key: {}}\n",
			want: []string{"targets[0]: api_key: exactly one of env or file is required"},
		},
		{
			name: "api key with no value",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - name: a\n    description: x\n    address: a:7233\n    namespace: a\n    api_key:\n",
			want: []string{"targets[0]: api_key: exactly one of env or file is required"},
		},
		{
			name: "tls with no value",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - name: a\n    description: x\n    address: a:7233\n    namespace: a\n    tls:\n",
			want: []string{"targets[0]: tls: cert_file and key_file are both required"},
		},
		{
			name: "tls without key_file",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, namespace: a, tls: {cert_file: /certs/a.crt}}\n",
			want: []string{"targets[0]: tls: cert_file and key_file are both required"},
		},
		{
			name: "api key and tls",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, namespace: a, api_key: {env: A_KEY}, tls: {cert_file: /certs/a.crt, key_file: /certs/a.key}}\n",
			want: []string{"targets[0]: at most one of api_key or tls is allowed"},
		},
		{
			name: "tls_server_name without api_key or tls, with a port, or with surrounding whitespace",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, tls_server_name: a.example.com, namespace: a}\n" +
				"  - {name: b, description: x, address: b:7233, tls_server_name: \"b.example.com:443\", namespace: b, api_key: {env: B_KEY}}\n" +
				"  - {name: c, description: x, address: c:7233, tls_server_name: \"c.example.com \", namespace: c, api_key: {env: C_KEY}}\n",
			want: []string{
				"targets[0]: tls_server_name: not allowed without api_key or tls, since with neither the server connects in plaintext",
				`targets[1]: tls_server_name: "b.example.com:443" must be a host name without a port`,
				`targets[2]: tls_server_name: "c.example.com " must not start or end with whitespace`,
			},
		},
		{
			name: "inline api key",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, namespace: a, api_key: secret}\n",
			want: []string{"cannot unmarshal !!str `secret` into config.Secret"},
		},
		{
			name: "payload redaction server with no value",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - name: a\n    description: x\n    address: a:7233\n    namespace: a\n    payload_handling: passthrough\n    payload_redaction_server:\n" +
				"  - {name: b, description: x, address: b:7233, namespace: b, payload_handling: passthrough, payload_redaction_server: \"\"}\n" +
				"  - {name: c, description: x, address: c:7233, namespace: c, payload_handling: passthrough, payload_redaction_server: null}\n",
			want: []string{"targets[0]: payload_redaction_server is empty", "targets[1]: payload_redaction_server is empty", "targets[2]: payload_redaction_server is empty"},
		},
		{
			name: "bad payload handling",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: a, description: x, address: a:7233, namespace: a, payload_handling: Decode}\n" +
				"  - {name: b, description: x, address: b:7233, namespace: b, payload_handling: decode}\n" +
				"  - {name: c, description: x, address: c:7233, namespace: c, payload_handling: decode, codec: missing}\n" +
				"  - {name: d, description: x, address: d:7233, namespace: d, payload_redaction_server: https://redact.example.com}\n" +
				"  - {name: e, description: x, address: e:7233, namespace: e, payload_handling: omit, payload_redaction_server: https://redact.example.com}\n" +
				"  - {name: f, description: x, address: f:7233, namespace: f, payload_handling: passthrough, payload_redaction_server: http://redact.example.com}\n" +
				"codecs:\n  c: {endpoint: https://codec.example.com}\n",
			want: []string{
				`targets[0]: payload_handling: "Decode" is not one of omit, passthrough or decode`,
				"targets[1]: codec is required with payload_handling decode",
				`targets[2]: codec "missing" is not one of codecs`,
				"targets[3]: payload_redaction_server requires payload_handling passthrough or decode",
				"targets[4]: payload_redaction_server requires payload_handling passthrough or decode",
				`targets[5]: payload_redaction_server: "http://redact.example.com" must be an https URL (http only for a loopback host) with a host and no user info, query or fragment`,
			},
		},
		{
			name: "bad codecs",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + `codecs:
  none: {}
  grpc: {endpoint: "grpc://{namespace}.codec.example.com"}
  plain: {endpoint: "http://{namespace}.codec.example.com"}
  neither: {endpoint: https://codec.example.com, authorization_header: {}}
`,
			want: []string{
				`codecs: "none": endpoint is required`,
				`codecs: "grpc": endpoint: "grpc://{namespace}.codec.example.com" must be an https URL (http only for a loopback host, or for any host with allow_plain_http: true) with a host and no user info, query or fragment`,
				`codecs: "plain": endpoint: "http://{namespace}.codec.example.com" must be an https URL (http only for a loopback host, or for any host with allow_plain_http: true) with a host and no user info, query or fragment`,
				`codecs: "neither": authorization_header: exactly one of env or file is required`,
			},
		},
		{
			name: "codec authorization header with no value",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "codecs:\n  c:\n    endpoint: https://codec.example.com\n    authorization_header:\n",
			want: []string{`codecs: "c": authorization_header: exactly one of env or file is required`},
		},
		{
			name: "codec authorization header with its lines commented out",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "codecs:\n  c:\n    endpoint: https://codec.example.com\n    authorization_header:\n      # env: CODEC_AUTH\n      # file: /keys/codec\n",
			want: []string{`codecs: "c": authorization_header: exactly one of env or file is required`},
		},
		{
			name: "codec passthrough headers with no value",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "codecs:\n  c:\n    endpoint: https://codec.example.com\n    passthrough_headers:\n",
			want: []string{`codecs: "c": passthrough_headers: at least one header is required`},
		},
		{
			name: "empty codec passthrough headers",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "codecs:\n  c:\n    endpoint: https://codec.example.com\n    passthrough_headers: []\n",
			want: []string{`codecs: "c": passthrough_headers: at least one header is required`},
		},
		{
			name: "bad codec passthrough header names",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + `codecs:
  c:
    endpoint: https://codec.example.com
    passthrough_headers:
      - {name: authorization}
      - {name: " "}
      - {send_as: X-A}
      - {name: "X Tenant"}
      - {name: X-B, send_as: "X:B"}
      - {name: X-C, send_as: " "}
      - name: X-D
        send_as:
      - {name: content-type}
      - {name: X-E, send_as: x-namespace}
      - {name: Host}
      - {name: Upgrade, send_as: X-Upgrade}
      - {name: X-F, send_as: transfer-encoding}
`,
			want: []string{
				`codecs: "c": passthrough_headers[0]: name "authorization" is not allowed, because the server must not pass on the access token that MCP clients send in their Authorization header`,
				`codecs: "c": passthrough_headers[1]: name is required`,
				`codecs: "c": passthrough_headers[2]: name is required`,
				`codecs: "c": passthrough_headers[3]: name "X Tenant" is not a valid HTTP header name`,
				`codecs: "c": passthrough_headers[4]: send_as "X:B" is not a valid HTTP header name`,
				`codecs: "c": passthrough_headers[5]: send_as is empty; leave it out to send the header under its name`,
				`codecs: "c": passthrough_headers[6]: send_as is empty`,
				`codecs: "c": passthrough_headers[7]: name "content-type" is not allowed, because the server or HTTP sets that header itself`,
				`codecs: "c": passthrough_headers[8]: send_as "x-namespace" is not allowed, because the server or HTTP sets that header itself`,
				`codecs: "c": passthrough_headers[9]: name "Host" is not allowed, because the server or HTTP sets that header itself`,
				`codecs: "c": passthrough_headers[10]: name "Upgrade" is not allowed, because the server or HTTP sets that header itself`,
				`codecs: "c": passthrough_headers[11]: send_as "transfer-encoding" is not allowed, because the server or HTTP sets that header itself`,
			},
		},
		{
			name: "codec passthrough header sent as Authorization with authorization_header",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "codecs:\n  c:\n    endpoint: https://codec.example.com\n    authorization_header: {env: CODEC_AUTH}\n    passthrough_headers: [{name: X-Codec-Authorization, send_as: Authorization}]\n",
			want: []string{`codecs: "c": passthrough_headers[0]: send_as "Authorization" is not allowed with authorization_header, which sets that header`},
		},
		{
			name: "conflicting codec passthrough headers",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + `codecs:
  c:
    endpoint: https://codec.example.com
    passthrough_headers:
      - {name: X-Tenant}
      - {name: x-tenant, send_as: X-Other}
      - {name: X-Org, send_as: X-TENANT}
      - {name: X-Team, send_as: x-other}
      - {name: x-org, send_as: ""}
`,
			want: []string{
				`codecs: "c": passthrough_headers[1]: name "x-tenant" conflicts with name "X-Tenant" of passthrough_headers[0]; header names are case-insensitive`,
				`codecs: "c": passthrough_headers[2]: send_as "X-TENANT" conflicts with name "X-Tenant" of passthrough_headers[0]; header names are case-insensitive`,
				`codecs: "c": passthrough_headers[3]: send_as "x-other" conflicts with send_as "X-Other" of passthrough_headers[1]; header names are case-insensitive`,
				`codecs: "c": passthrough_headers[4]: name "x-org" conflicts with name "X-Org" of passthrough_headers[2]; header names are case-insensitive`,
			},
		},
		{
			name: "auth with no value",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "auth:\n",
			want: []string{"auth: resource is required", "auth: issuer is required", "auth: audience is required", "auth: required_scopes: at least one scope is required"},
		},
		{
			name: "bad auth URLs and a blank audience",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + `auth:
  resource: http://mcp.example.com/mcp
  issuer: "https://idp.example.com?tenant=1"
  audience: " "
  authorization_server: "https://user@idp.example.com"
`,
			want: []string{
				`auth: resource: "http://mcp.example.com/mcp" must be an https URL (http only for a loopback host)`,
				`auth: issuer: "https://idp.example.com?tenant=1" must be`,
				"auth: audience is required",
				`auth: authorization_server: "https://user@idp.example.com" must be`,
			},
		},
		{
			name: "more bad auth URLs",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + `auth:
  resource: "https://"
  issuer: "https://idp.example.com/#tenant"
  authorization_server: "not a url"
`,
			want: []string{
				`auth: resource: "https://" must be`,
				`auth: issuer: "https://idp.example.com/#tenant" must be`,
				`auth: authorization_server: "not a url" must be`,
			},
		},
		{
			name: "empty required scopes",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "auth:\n  resource: https://mcp.example.com/mcp\n  issuer: https://idp.example.com\n  audience: a\n  required_scopes: []\n",
			want: []string{"auth: required_scopes: at least one scope is required"},
		},
		{
			name: "bad scopes",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "auth:\n  resource: https://mcp.example.com/mcp\n  issuer: https://idp.example.com\n  audience: a\n  required_scopes: [Temporal.Read, 'Temporal Read']\n  scopes_supported: ['', 'a b', 'a\"b', 'a\\b', 'é']\n",
			want: []string{
				`auth: required_scopes[1]: "Temporal Read" is not a scope`,
				`auth: scopes_supported[0]: "" is not a scope`,
				`auth: scopes_supported[1]: "a b" is not a scope`,
				`auth: scopes_supported[2]: "a\"b" is not a scope`,
				`auth: scopes_supported[3]: "a\\b" is not a scope`,
				`auth: scopes_supported[4]: "é" is not a scope`,
			},
		},
		{
			name: "auth without authorization",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "auth:\n  resource: https://mcp.example.com/mcp\n  issuer: https://idp.example.com\n  audience: a\n",
			want: []string{"authorization: required with an auth section"},
		},
		{
			name: "authorization without auth",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + validAuthorization,
			want: []string{"authorization: not allowed without an auth section"},
		},
		{
			name: "authorization with no value and no auth",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "authorization:\n",
			want: []string{"authorization: not allowed without an auth section"},
		},
		{
			name: "authorization with no value",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "auth:\n  resource: https://mcp.example.com/mcp\n  issuer: https://idp.example.com\n  audience: a\nauthorization:\n",
			want: []string{"authorization: rules: at least one rule is required"},
		},
		{
			name: "bad profiles and rules",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "auth:\n  resource: https://mcp.example.com/mcp\n  issuer: https://idp.example.com\n  audience: a\n" + `authorization:
  profiles:
    empty: {}
    bad-targets: {tools: [get_workflows], targets: [production, staging]}
    both: {tools: [get_workflows], tools_deny: [count_workflows], targets: [prod]}
    blank-tools:
      tools:
      targets: [prod]
    empty-tools: {tools: [], targets: [prod]}
    blank-deny:
      tools_deny:
      targets: [prod]
    empty-deny: {tools_deny: [], targets: [prod]}
  rules:
    - {claim_name: groups, profile: empty}
    - {claim_name: " ", claim_value: a, profile: empty}
    - {claim_name: groups, claim_value: a, profile: missing}
    - {claim_name: groups, claim_value: a}
    - {claim_name: " groups ", claim_value: a, profile: empty}
    - {claim_name: groups, claim_value: true, profile: empty}
    - {claim_name: scp, claim_value: "openid temporal.orders", profile: empty}
`,
			want: []string{
				`authorization: profiles: "bad-targets": targets[0]: unknown target "production"; profiles name targets by name, not alias`,
				`authorization: profiles: "bad-targets": targets[1]: unknown target "staging"`,
				`authorization: profiles: "empty": targets: at least one target is required`,
				`authorization: profiles: "both": at most one of tools or tools_deny is allowed`,
				`authorization: profiles: "blank-tools": tools: at least one tool is required`,
				`authorization: profiles: "empty-tools": tools: at least one tool is required`,
				`authorization: profiles: "blank-deny": tools_deny: at least one tool is required`,
				`authorization: profiles: "empty-deny": tools_deny: at least one tool is required`,
				"authorization: rules[0]: claim_value is required",
				"authorization: rules[1]: claim_name is required",
				`authorization: rules[2]: profile "missing" is not one of authorization: profiles`,
				"authorization: rules[3]: profile is required",
				`authorization: rules[4]: claim_name " groups " has leading or trailing whitespace, which no claim name matches`,
				`authorization: rules[5]: claim_value: true is not a string, and rules match only string claim values; quote it to match the string "true"`,
				`authorization: rules[6]: claim_value "openid temporal.orders" contains a space, which no scp entry does; write one scope per rule`,
			},
		},
		{
			name: "bad workflows",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n  - name: a\n    description: x\n    address: a:7233\n    namespace: a\n    workflows:\n" +
				"      - {}\n" +
				"      - {type: W, task_queue: q}\n" +
				"      - {type: W, task_queue: \" \"}\n" +
				"      - {type: X, task_queue: q, input_schema: [{type: object}, {type: object, properties: {true: {}}}, .inf]}\n" +
				"      - {type: OrderRefundWorkflow, task_queue: q}\n" +
				"      - file: workflow.json\n",
			want: []string{
				"targets[0]: workflows[0]: type is required",
				"targets[0]: workflows[0]: task_queue is required",
				`targets[0]: workflows[2]: type "W" conflicts with the type of workflows[1]`,
				"targets[0]: workflows[2]: task_queue is required",
				"targets[0]: workflows[3]: input_schema[1] cannot be written as JSON; its map keys must be strings or integers, and its numbers finite: ",
				"targets[0]: workflows[3]: input_schema[2] cannot be written as JSON; its map keys must be strings or integers, and its numbers finite: ",
				`targets[0]: workflows[5]: file: testdata/workflow.json: type "OrderRefundWorkflow" conflicts with the type of workflows[4]`,
			},
		},
		{
			name: "workflow file with another field",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "    workflows: [{file: workflow.json, task_queue: orders}]\n",
			want: []string{"targets[0]: workflows[0]: file: not allowed with other fields, which go in the file"},
		},
		{
			name: "workflow file with an empty type",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "    workflows: [{file: workflow.json, type: \"\"}]\n",
			want: []string{"targets[0]: workflows[0]: file: not allowed with other fields, which go in the file"},
		},
		{
			name: "workflow file key with no value",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "    workflows: [{file: }]\n",
			want: []string{"targets[0]: workflows[0]: file is empty"},
		},
		{
			name: "empty workflow file",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "    workflows: [{file: workflow-empty.json}]\n",
			want: []string{"targets[0]: workflows[0]: file: testdata/workflow-empty.json: workflow file is empty"},
		},
		{
			name: "missing workflow file",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "    workflows: [{file: missing.json}]\n",
			want: []string{"targets[0]: workflows[0]: file: open testdata/missing.json: "},
		},
		{
			name: "workflow file with an unknown key",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "    workflows: [{file: workflow-unknown-key.json}]\n",
			want: []string{"targets[0]: workflows[0]: file: testdata/workflow-unknown-key.json: yaml: unmarshal errors:\n  line 1: field taskQueue not found in type config.Workflow"},
		},
		{
			name: "workflow file with a file key",
			yaml: "listen: 127.0.0.1:8080\n" + validTargets + "    workflows: [{file: workflow-file-key.yaml}]\n",
			want: []string{"targets[0]: workflows[0]: file: testdata/workflow-file-key.yaml: file: not allowed in a workflow file"},
		},
		{
			name: "profile workflows that its targets do not declare",
			yaml: "listen: 127.0.0.1:8080\ntargets:\n" +
				"  - {name: prod, description: x, address: a:7233, namespace: a, workflows: [{type: W, task_queue: q}]}\n" +
				"  - {name: staging, description: x, address: a:7233, namespace: b, workflows: [{type: V, task_queue: q}]}\n" +
				"auth:\n  resource: https://mcp.example.com/mcp\n  issuer: https://idp.example.com\n  audience: a\n" + `authorization:
  profiles:
    p: {tools: [start_workflow], workflows: [W, V, X], targets: [prod]}
  rules:
    - {claim_name: groups, claim_value: a, profile: p}
`,
			want: []string{
				`authorization: profiles: "p": workflows[1]: workflow type "V" is not in the workflows of any of the profile's targets`,
				`authorization: profiles: "p": workflows[2]: workflow type "X" is not in the workflows of any of the profile's targets`,
			},
		},
		{
			name: "all errors reported",
			yaml: "listen: 0.0.0.0:8080\ntargets:\n  - {name: a}\n",
			want: []string{
				"must be a loopback IP address",
				"targets[0]: description is required",
				"targets[0]: address is required",
				"targets[0]: namespace is required",
			},
		},
	})
}

func TestParseTokenExchangeInvalid(t *testing.T) {
	parseInvalid(t, []invalidConfig{
		{
			name: "token exchange config with keys of the other schema",
			yaml: "listen: 0.0.0.0:8443\ntoken_exchange: {resource: https://mcp.example.com/mcp, issuer: https://idp.example.com, audience: a, required_scopes: [s], client_id: c, private_key: {file: k}}\n" +
				validTargets + validAuthorization + "namespaces:\n  a.acct: {description: x, tls_server_name: a}\n",
			want: []string{
				"field issuer not found in type config.TokenExchange",
				"field audience not found in type config.TokenExchange",
				"field targets not found in type config.tokenExchangeFile",
				"field authorization not found in type config.tokenExchangeFile",
				"field description not found in type config.NamespaceSettings",
				"field tls_server_name not found in type config.NamespaceSettings",
			},
		},
		{
			name: "token exchange config with blank and bad fields",
			yaml: `listen: 0.0.0.0:8443
token_exchange:
  client_id: " "
namespaces:
  aa.acct: {aliases: [BB.ACCT, "ſtore.acct1", Store.acct1, "\u212Aey.acct1"], address: vpce.example.com}
  bb.acct: {codec: missing}
  cc.acct: {payload_handling: passthrough, payload_redaction_server: }
  payments-prod: {}
`,
			want: []string{
				"token_exchange: client_id is required",
				`namespaces: "aa.acct": address: address vpce.example.com: missing port`,
				`namespaces: "aa.acct": alias "BB.ACCT" has the form of a namespace ID when case is ignored`,
				`namespaces: "aa.acct": alias "ſtore.acct1" has the form of a namespace ID when case is ignored`,
				`namespaces: "aa.acct": alias "Store.acct1" has the form of a namespace ID when case is ignored`,
				"namespaces: \"aa.acct\": alias \"\u212Aey.acct1\" has the form of a namespace ID when case is ignored",
				`namespaces: "bb.acct": codec "missing" is not one of codecs`,
				`namespaces: "cc.acct": payload_redaction_server is empty`,
				`namespaces: "payments-prod": not a namespace ID`,
			},
		},
		{
			name: "token exchange with no value",
			yaml: "listen: 0.0.0.0:8443\ntoken_exchange:\n",
			want: []string{"token_exchange: resource is required", "token_exchange: client_id is required", "token_exchange: private_key: exactly one of env or file is required"},
		},
		{
			name: "workflow files with another field in two namespaces",
			yaml: "listen: 0.0.0.0:8443\ntoken_exchange: {}\nnamespaces:\n  b.acct: {workflows: [{file: workflow.json, task_queue: orders}]}\n  a.acct: {workflows: [{file: workflow.json, task_queue: orders}]}\n",
			want: []string{`namespaces: "a.acct": workflows[0]: file: not allowed with other fields, which go in the file`},
		},
	})
}
