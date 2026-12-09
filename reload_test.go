package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/temporalio/temporal-mcp/internal/config"
)

func TestWatchConfig(t *testing.T) {
	// At each step, watchConfig gets a tick, or a SIGHUP with hup, reads read, or an unreadable file if read is "",
	// and then reloads reload, or does not reload if reload is "".
	steps := []struct {
		read   string
		hup    bool
		reload string
	}{
		{read: "a"}, {read: "b, half written"}, {read: "b"}, {read: "b", reload: "b"}, {read: "b"},
		{read: "b", hup: true, reload: "b"},
		{read: ""}, {read: "", reload: "unreadable"}, {read: ""}, {read: "b"}, {read: "b", reload: "b"},
	}
	ticks, hups, reloads := make(chan time.Time), make(chan os.Signal), make(chan string)
	reads := 0
	read := func() ([]byte, error) {
		reads++
		if steps[reads-1].read == "" {
			return nil, os.ErrNotExist
		}
		return []byte(steps[reads-1].read), nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go watchConfig(ctx, read, []byte("a"), ticks, hups, func(data []byte, err error) {
		if err != nil {
			data = []byte("unreadable")
		}
		reloads <- string(data)
	})
	for i, step := range steps {
		tick, hup := ticks, hups
		if step.hup {
			tick = nil
		} else {
			hup = nil
		}
		select {
		case tick <- time.Time{}:
		case hup <- syscall.SIGHUP:
		case got := <-reloads:
			t.Fatalf("before step %d, reloaded %q", i, got)
		}
		if step.reload == "" {
			continue
		}
		select {
		case got := <-reloads:
			if got != step.reload {
				t.Errorf("step %d reloaded %q, want %q", i, got, step.reload)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("step %d did not reload %q", i, step.reload)
		}
	}
}

func TestCheckRestartOnly(t *testing.T) {
	// cfg returns a config that sets each field the server reads only at startup, edited by change; with exchange,
	// a token exchange config.
	cfg := func(exchange bool, change func(*config.Config)) *config.Config {
		c := &config.Config{
			Settings: config.Settings{
				Listen:       "127.0.0.1:8080",
				ListenTLS:    &config.Certificate{CertFile: "tls.crt", KeyFile: "tls.key"},
				AuditLogFile: "audit.log",
				ErrorLogFile: "error.log",
			},
			Auth: &config.Auth{Resource: "https://mcp.example.com/mcp", Audience: "a"},
		}
		if exchange {
			c.TokenExchange = &config.TokenExchange{ClientID: "c", PrivateKey: config.Secret{File: "c.key"}}
		}
		change(c)
		return c
	}
	for _, tt := range []struct {
		exchange bool
		change   func(*config.Config)
		want     string
	}{
		{false, func(c *config.Config) { c.ListenTLS.KeyFile = "other.key" }, "listen_tls: "},
		{false, func(c *config.Config) { c.Auth.Audience = "b" }, "auth: "},
		{false, func(c *config.Config) { c.AuditLogFile = "other.log" }, "audit_log_file: "},
		{false, func(c *config.Config) { c.ErrorLogFile = "other.log" }, "error_log_file: "},
		{false, func(c *config.Config) { c.Listen, c.Auth.Audience = "127.0.0.1:8081", "b" }, "listen, auth: "},
		{false, func(c *config.Config) {
			c.Targets, c.Authorization, c.ShutdownTimeout = []config.Target{{Name: "b"}}, &config.Authorization{}, time.Second
		}, "<nil>"},
		{false, func(c *config.Config) { c.TokenExchange = &config.TokenExchange{} }, "auth, token_exchange: "},
		{true, func(c *config.Config) { c.TokenExchange.PrivateKey.File = "d.key" }, "token_exchange: "},
		{true, func(c *config.Config) {
			c.Targets = []config.Target{{Name: "a.acct", Address: "vpce.example.com:7233", Namespace: "a.acct", TargetSettings: config.TargetSettings{PayloadHandling: config.PayloadPassthrough}}}
			c.Codecs, c.AllowWrites = map[string]config.Codec{"c": {Endpoint: "https://codec.example.com"}}, true
		}, "<nil>"},
	} {
		if got := fmt.Sprint(checkRestartOnly(cfg(tt.exchange, func(*config.Config) {}), cfg(tt.exchange, tt.change))); !strings.HasPrefix(got, tt.want) {
			t.Errorf("checkRestartOnly = %s, want %s...", got, tt.want)
		}
	}
}

func TestTargetChanges(t *testing.T) {
	// parse returns a token exchange config whose namespace orders.acct has settings.
	parse := func(settings string) *config.Config {
		cfg, err := config.Parse([]byte("listen: 0.0.0.0:8443\ntoken_exchange: {resource: https://mcp.example.com/mcp, audience: a, required_scopes: [s], client_id: c, private_key: {file: k}}\nnamespaces:\n  orders.acct: "+settings+"\n"), "")
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	if got := fmt.Sprint(targetChanges(parse("{}"), parse("{address: vpce.example.com:7233}"))); got != "[] [] [orders.acct]" {
		t.Errorf("targetChanges of an address change = %s, want [] [] [orders.acct]", got)
	}
}
