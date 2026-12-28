package identity

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/oauth2"

	"github.com/temporalio/temporal-mcp/internal/config"
)

const (
	// signInClientID is Temporal Cloud's OAuth native app for temporal-mcp, which redirects to signInRedirectURL.
	signInClientID    = "VDWqJgHCVgMKLxjJQmmcbfFAQRLT0G14"
	signInRedirectURL = "http://localhost:56629/callback"
	// signInTimeout is how long a sign-in waits for the browser to come back to the redirect URL.
	signInTimeout = 5 * time.Minute
)

// A SignIn signs the server in to Temporal Cloud as the user, in the user's browser, with the authorization code flow
// and PKCE, for an access token to Temporal Cloud's API and a refresh token. It keeps the login in a file of its own in
// the user's config directory, so that the server's next start reuses it.
type SignIn struct {
	conf   *oauth2.Config
	open   func(url string) error
	stderr io.Writer
	logger *slog.Logger
	mu     sync.Mutex
	token  *oauth2.Token
	// renewal is the last call that renewed token.
	renewal *call
}

// NewSignIn returns a SignIn that prints each sign-in URL to stderr, in case the browser does not open, and logs to logger.
func NewSignIn(stderr io.Writer, logger *slog.Logger) *SignIn {
	return &SignIn{
		conf: &oauth2.Config{
			ClientID: signInClientID,
			Endpoint: oauth2.Endpoint{
				AuthURL:   config.TemporalCloudIssuer + "authorize",
				TokenURL:  config.TemporalCloudIssuer + "oauth/token",
				AuthStyle: oauth2.AuthStyleInParams,
			},
			RedirectURL: signInRedirectURL,
			// offline_access gets the refresh token.
			Scopes: []string{"user", "offline_access"},
		},
		open:   openBrowser,
		stderr: stderr,
		logger: logger,
	}
}

// Token returns an access token for Temporal Cloud's API that is valid for at least expiryMargin more: the one it last
// returned, or else the saved one, or one it refreshes, or one it signs in for, saving the login when it changes.
// Concurrent calls share one renewal, which goes on after ctx is done so that a later call can get its token. The call
// after a failed renewal starts a new one.
func (s *SignIn) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	if s.token.Valid() && time.Until(s.token.Expiry) > expiryMargin {
		defer s.mu.Unlock()
		return s.token.AccessToken, nil
	}
	if s.renewal == nil || s.renewal.isDone() {
		s.renewal = startCall(s.logger, "signing in to Temporal Cloud", s.renew)
	}
	c := s.renewal
	s.mu.Unlock()
	if err := c.wait(ctx); err != nil {
		return "", err
	}
	if c.err != nil {
		return "", c.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.token.AccessToken, nil
}

func (s *SignIn) renew() (err error) {
	defer func() {
		// The error reaches tool results, and a refusal keeps its type, which decides the tool error's code.
		if err != nil {
			capped := fmt.Errorf("%.*s", maxLoggedChars, err)
			if errors.As(err, new(SignInRefusedError)) {
				capped = SignInRefusedError{Err: capped}
			}
			err = capped
		}
	}()
	ctx := context.WithValue(context.Background(), oauth2.HTTPClient, httpClient)
	// The saved login may be newer than s.token, from another of the user's servers. When the file has no login or an
	// older one, such as after saving failed, renew refreshes s.token instead.
	login := s.load()
	s.mu.Lock()
	if s.token != nil && (login == nil || login.Expiry.Before(s.token.Expiry)) {
		// A copy, since the token source below changes the token it starts with.
		held := *s.token
		login = &held
	}
	s.mu.Unlock()
	token, err := oauth2.ReuseTokenSourceWithExpiry(login, s.conf.TokenSource(ctx, login), expiryMargin).Token()
	if err != nil {
		// Only a refused refresh token calls for a new sign-in; the next call retries a refresh that failed otherwise.
		if login != nil && login.RefreshToken != "" && !refused(err) {
			s.logger.Warn("cannot refresh the Temporal Cloud login", "error", err.Error())
			return fmt.Errorf("the login could not be refreshed; call again to retry: %w", err)
		}
		if login != nil {
			s.logger.Warn("cannot refresh the Temporal Cloud login, so signing in again", "error", err.Error())
		}
		if token, err = s.signIn(ctx); err != nil {
			s.logger.Error("cannot sign in to Temporal Cloud", "error", err.Error())
			return err
		}
	}
	if token != login {
		if err := save(token); err != nil {
			s.logger.Error("cannot save the Temporal Cloud login, so the server keeps it only until it stops", "error", err.Error())
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.token = token
	return nil
}

// A SignInRefusedError is the error of a sign-in that the user declined or that Temporal Cloud refused.
type SignInRefusedError struct{ Err error }

func (e SignInRefusedError) Error() string { return e.Err.Error() }

// refused reports whether err is the token endpoint's refusal of a grant: a response with a 4xx status other than 429.
func refused(err error) bool {
	var re *oauth2.RetrieveError
	return errors.As(err, &re) && re.Response != nil && re.Response.StatusCode >= 400 && re.Response.StatusCode < 500 && re.Response.StatusCode != http.StatusTooManyRequests
}

// signIn opens the authorization URL in the user's browser and waits up to signInTimeout for the browser to come back
// to the redirect URL with an authorization code, which it exchanges for a token before it answers the browser, so that
// the page shows whether the sign-in worked. A return with another state, such as a reloaded page from an earlier
// sign-in, gets an error page and leaves the sign-in waiting.
func (s *SignIn) signIn(ctx context.Context) (*oauth2.Token, error) {
	redirect, err := url.Parse(s.conf.RedirectURL)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", redirect.Host)
	if err != nil {
		return nil, fmt.Errorf("%w; another program, such as another temporal-mcp that is signing in, may be using the port that the sign-in page returns to", err)
	}
	verifier, state := oauth2.GenerateVerifier(), rand.Text()
	type result struct {
		token *oauth2.Token
		err   error
	}
	results := make(chan result, 1)
	// finished is set by the first return with this sign-in's state, which alone finishes it.
	var finished atomic.Bool
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != redirect.Path {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		if q.Get("state") != state {
			http.Error(w, "This link is from an earlier sign-in to Temporal Cloud. Use the newest sign-in page.", http.StatusBadRequest)
			return
		}
		if !finished.CompareAndSwap(false, true) {
			http.Error(w, "This sign-in has already finished.", http.StatusConflict)
			return
		}
		var res result
		switch {
		case q.Get("error") != "":
			res.err = fmt.Errorf("the sign-in page returned error %.*q: %.*q", maxLoggedChars, q.Get("error"), maxLoggedChars, q.Get("error_description"))
			// RFC 6749's server_error and temporarily_unavailable report passing failures, so they leave the call retryable.
			if e := q.Get("error"); e != "server_error" && e != "temporarily_unavailable" {
				res.err = SignInRefusedError{Err: res.err}
			}
		case q.Get("code") == "":
			res.err = errors.New("the sign-in page returned no authorization code")
		default:
			res.token, res.err = s.conf.Exchange(ctx, q.Get("code"), oauth2.VerifierOption(verifier))
			if refused(res.err) {
				res.err = SignInRefusedError{Err: res.err}
			}
		}
		if res.err != nil {
			http.Error(w, fmt.Sprintf("Signing in to Temporal Cloud failed: %.*s\n\nTo sign in again, have your agent call the tool again.", maxLoggedChars, res.err), http.StatusBadRequest)
		} else {
			io.WriteString(w, "Signed in to Temporal Cloud. You can close this window.")
		}
		results <- res
	})}
	go srv.Serve(ln)
	defer func() {
		// Unlike Close, Shutdown lets the browser get its response.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	}()

	authURL := s.conf.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oauth2.SetAuthURLParam("audience", temporalAudience))
	fmt.Fprintf(s.stderr, "Opening a browser to sign in to Temporal Cloud. If it does not open, go to: %s\n", authURL)
	if err := s.open(authURL); err != nil {
		s.logger.Warn("cannot open a browser to sign in to Temporal Cloud", "error", err.Error())
	}
	timer := time.NewTimer(signInTimeout)
	defer timer.Stop()
	select {
	case res := <-results:
		return res.token, res.err
	case <-timer.C:
		return nil, fmt.Errorf("the sign-in page opened in your browser was not completed within %v; call again to open a new one", signInTimeout)
	}
}

func openBrowser(u string) error {
	name := "xdg-open"
	if runtime.GOOS == "darwin" {
		name = "open"
	}
	cmd := exec.Command(name, u)
	if err := cmd.Start(); err != nil {
		return err
	}
	go cmd.Wait()
	return nil
}

// loginPath returns the path of the server's own login file, in the Temporal CLI's config directory.
func loginPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "temporalio", "temporal-mcp-login.json"), nil
}

// load returns the saved login, or nil if there is none or it cannot be read.
func (s *SignIn) load() *oauth2.Token {
	path, err := loginPath()
	var data []byte
	if err == nil {
		data, err = os.ReadFile(path)
	}
	var token *oauth2.Token
	if err == nil {
		err = json.Unmarshal(data, &token)
	}
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			s.logger.Warn("cannot read the saved Temporal Cloud login", "error", err.Error())
		}
		return nil
	}
	return token
}

// save writes token to the login file, readable only by the user, through a temporary file so that a reader never
// sees part of it.
func save(token *oauth2.Token) error {
	path, err := loginPath()
	if err != nil {
		return err
	}
	data, err := json.Marshal(token)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	// CreateTemp makes the file readable only by the user.
	f, err := os.CreateTemp(filepath.Dir(path), ".temporal-mcp-login-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
