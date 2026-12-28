// Temporal-mcp runs an MCP server that gives AI agents access to Temporal
// targets.
package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/temporalio/temporal-mcp/internal/config"
	"github.com/temporalio/temporal-mcp/internal/identity"
	"github.com/temporalio/temporal-mcp/internal/payload"
	"github.com/temporalio/temporal-mcp/internal/server"
	"github.com/temporalio/temporal-mcp/internal/temporal"
)

const (
	name       = "temporal-mcp"
	serverName = "temporal"
)

var version = "dev"

// cancelGrace is how long the tool calls still running at the shutdown timeout
// have, once cancelled, to end and write their audit records.
const cancelGrace = time.Second

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		os.Exit(1)
	}
}

func run(args []string, stdin io.ReadCloser, stdout io.WriteCloser, stderr io.Writer) error {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "", "path to the YAML config file (required)")
	stdio := flags.Bool("stdio", false, "serve MCP over stdin and stdout, for an MCP client that launches the server, rather than over HTTP")
	watch := flags.Bool("watch-config", false, "reload the --config file when it changes or the server gets SIGHUP, keeping the last good config when a reload fails")
	printVersion := flags.Bool("version", false, "print the version and exit")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *printVersion {
		fmt.Fprintln(stdout, name, version)
		return nil
	}
	if *configPath == "" {
		return errors.New("--config is required")
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	// With --watch-config, SIGHUP reloads the config, so it is caught from the start: one that arrives while the
	// server starts reloads the config once the server has started, rather than stopping it.
	var hup chan os.Signal
	if *watch {
		hup = make(chan os.Signal, 1)
		signal.Notify(hup, syscall.SIGHUP)
		defer signal.Stop(hup)
	}

	dir, err := filepath.Abs(filepath.Dir(*configPath))
	if err != nil {
		return err
	}
	parse := func(data []byte) (*config.Config, error) { return config.Parse(data, dir) }
	if *stdio {
		// Broken client pipes must not stop calls before they are audited.
		signal.Ignore(syscall.SIGPIPE)
		parse = func(data []byte) (*config.Config, error) { return config.ParseStdio(data, dir) }
	}
	data, err := os.ReadFile(*configPath)
	var cfg *config.Config
	if err == nil {
		cfg, err = parse(data)
	}
	if err != nil {
		return fmt.Errorf("invalid config %s: %w", *configPath, err)
	}

	// Over stdio, stdout carries only MCP messages, so the audit records default to stderr.
	var records io.Writer = stdout
	if *stdio {
		records = stderr
	}
	records, err = openLog(cfg.AuditLogFile, records)
	if err != nil {
		return fmt.Errorf("invalid config %s: audit_log_file: %w", *configPath, err)
	}
	logs, err := openLog(cfg.ErrorLogFile, stderr)
	if err != nil {
		return fmt.Errorf("invalid config %s: error_log_file: %w", *configPath, err)
	}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	mcpTransport := "http"
	switch {
	case *stdio:
		mcpTransport = "stdio"
	case cfg.ListenTLS != nil:
		mcpTransport = "https"
	}
	// Every config's clients share one sign-in, which only a token exchange config with --stdio uses, so that a reload keeps the login.
	signIn := identity.NewSignIn(stderr, logger)
	open := func(cfg *config.Config) (*temporal.Clients, *payload.Renderer, error) {
		return openTargets(cfg, mcpTransport, logger, signIn)
	}
	clients, payloads, err := open(cfg)
	if err != nil {
		return fmt.Errorf("invalid config %s: %w", *configPath, err)
	}

	// Cancelling calls cancels the tool calls in progress.
	calls, cancelCalls := context.WithCancel(context.Background())
	defer cancelCalls()
	subscriptions, cancelSubscriptions := context.WithCancel(context.Background())
	defer cancelSubscriptions()
	s, err := server.NewServer(calls, subscriptions, serverName, version, cfg, clients, payloads, records, logger)
	if err != nil {
		return fmt.Errorf("invalid config %s: %w", *configPath, err)
	}
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var current atomic.Pointer[config.Config]
	current.Store(cfg)
	if *watch {
		ticker := time.NewTicker(configPollInterval)
		defer ticker.Stop()
		read := func() ([]byte, error) { return os.ReadFile(*configPath) }
		go watchConfig(signals, read, data, ticker.C, hup, reloadConfig(s, &current, parse, open, logger))
	}
	timeout := func() time.Duration { return cmp.Or(current.Load().ShutdownTimeout, config.DefaultShutdownTimeout) }
	if *stdio {
		transport := &stdioTransport{
			IOTransport: mcp.IOTransport{Reader: stdin, Writer: stdout},
			eof:         make(chan struct{}), drained: make(chan struct{}), closed: make(chan struct{}),
		}
		session, err := s.Connect(context.Background(), transport, nil)
		if err != nil {
			return err
		}
		done := make(chan error, 1)
		go func() { done <- session.Wait() }()
		select {
		case err := <-done:
			return err
		case <-signals.Done():
		case <-transport.eof:
		}
		// A second signal stops the process at once, including after stdin closes.
		stop()
		cancelSubscriptions()
		go func() {
			transport.drain()
			_ = session.Close()
		}()
		return shutdown(func(ctx context.Context) error {
			select {
			case err := <-done:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		}, timeout(), cancelCalls, stderr, logger)
	}

	srv := &http.Server{Handler: server.NewMux(s.Server, cfg, logger), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn)}
	// Shutdown waits up to 5s for a connection that has not sent a request yet, such
	// as one a client dialed and left unused in its pool, so close those right away.
	var unused sync.Map
	srv.ConnState = func(c net.Conn, state http.ConnState) {
		if state == http.StateNew {
			unused.Store(c, nil)
		} else {
			unused.Delete(c)
		}
	}
	srv.RegisterOnShutdown(func() {
		unused.Range(func(c, _ any) bool { c.(net.Conn).Close(); return true })
	})
	if cfg.ListenTLS != nil {
		if err := cfg.ListenTLS.Check(logger); err != nil {
			return fmt.Errorf("invalid config %s: listen_tls: %w", *configPath, err)
		}
		srv.TLSConfig = &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert, err := cfg.ListenTLS.Load()
			if err != nil {
				logger.Error("cannot load listen_tls certificate", "error", err.Error())
			}
			return cert, err
		}}
	}

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	fmt.Fprintf(stderr, "%s: listening on %s://%s/mcp\n", name, mcpTransport, ln.Addr())

	served := make(chan error, 1)
	go func() {
		if srv.TLSConfig != nil {
			served <- srv.ServeTLS(ln, "", "")
			return
		}
		served <- srv.Serve(ln)
	}()
	select {
	case err := <-served:
		return err
	case <-signals.Done():
	}
	// A second signal stops the process at once.
	stop()
	cancelSubscriptions()
	return shutdown(srv.Shutdown, timeout(), cancelCalls, stderr, logger)
}

// shutdown waits up to timeout for requests to drain, then cancels those still
// running and waits up to cancelGrace for them to end and write their audit records.
func shutdown(drain func(context.Context) error, timeout time.Duration, cancelCalls context.CancelFunc, stderr io.Writer, logger *slog.Logger) error {
	fmt.Fprintf(stderr, "%s: shutting down\n", name)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	logger.Warn("cancelling the requests still in progress at the shutdown timeout", "shutdown_timeout", timeout)
	cancelCalls()
	ctx, cancel = context.WithTimeout(context.Background(), cancelGrace)
	defer cancel()
	if err := drain(ctx); err != nil {
		return fmt.Errorf("requests still in progress %s after they were cancelled", cancelGrace)
	}
	return nil
}

// openTargets checks cfg's secrets and returns the clients, which sign in with
// signIn, and the payload renderer for its targets.
func openTargets(cfg *config.Config, mcpTransport string, logger *slog.Logger, signIn *identity.SignIn) (*temporal.Clients, *payload.Renderer, error) {
	// Reported with NewClients' errors, so that a bad secret doesn't hide them.
	secretsErr := cfg.CheckSecrets()
	clients, err := temporal.NewClients(cfg, mcpTransport, name, version, logger, temporal.WithSignIn(signIn))
	if err != nil {
		return nil, nil, errors.Join(secretsErr, err)
	}
	if secretsErr != nil {
		clients.Close()
		return nil, nil, secretsErr
	}
	payloads, err := payload.NewRenderer(cfg, logger)
	if err != nil {
		clients.Close()
		return nil, nil, err
	}
	return clients, payloads, nil
}

func openLog(path string, fallback io.Writer) (io.Writer, error) {
	if path == "" {
		return fallback, nil
	}
	return os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
}
