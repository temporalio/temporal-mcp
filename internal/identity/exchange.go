package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/google/uuid"

	"github.com/temporalio/temporal-mcp/internal/config"
)

const (
	tokenExchangeGrant = "urn:ietf:params:oauth:grant-type:token-exchange"
	accessTokenType    = "urn:ietf:params:oauth:token-type:access_token"
	jwtBearerAssertion = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
	assertionLifetime  = time.Minute
	// expiryMargin must outlast a Temporal call that starts with the token, plus clock skew between here and Temporal.
	expiryMargin = time.Minute
	// temporalAudience is the audience of the Temporal tokens that the server requests.
	temporalAudience = "https://saas-api.tmprl.cloud"
)

// An ExchangeRefusedError is the error of a token exchange that the issuer refused with an HTTP 4xx status other than 429.
type ExchangeRefusedError struct{ error }

// An ExchangeRateLimitedError is the error of a token exchange that the issuer rate-limited with an HTTP 429 status.
type ExchangeRateLimitedError struct {
	error
	// RetryAfter is the wait that the response's Retry-After header asks for, or 0 if it asks for none.
	RetryAfter time.Duration
}

// TokenExchange returns a function that exchanges a caller's access token from a's issuer for a Temporal token, at the
// token endpoint of the issuer's discovery document (RFC 8693), authenticating as e's client with a private key JWT
// (RFC 7523), and logs each exchange that fails. Callers with the same access token share an exchange in progress, and
// reuse its token until expiryMargin before the expires_in of its response; a token whose response has no expires_in
// is not reused. The function's errors carry no token, key or response body, and are ExchangeRefusedErrors when the
// issuer refuses the exchange and ExchangeRateLimitedErrors when it rate-limits it.
func TokenExchange(a *config.Auth, e *config.TokenExchange, logger *slog.Logger) func(ctx context.Context, caller *Caller) (string, error) {
	iss := issuerFor(a, logger)
	iss.requireTokenURL = true
	exchange := func(ctx context.Context, accessToken string) (string, time.Duration, error) {
		_, tokenURL, err := iss.discover(ctx)
		if err != nil {
			return "", 0, err
		}
		assertion, err := clientAssertion(e, a.Issuer)
		if err != nil {
			return "", 0, err
		}
		return iss.exchange(ctx, tokenURL, url.Values{
			"grant_type":            {tokenExchangeGrant},
			"subject_token":         {accessToken},
			"subject_token_type":    {accessTokenType},
			"requested_token_type":  {accessTokenType},
			"audience":              {temporalAudience},
			"client_id":             {e.ClientID},
			"client_assertion_type": {jwtBearerAssertion},
			"client_assertion":      {assertion},
		})
	}
	var mu sync.Mutex
	tokens := map[string]*exchangedToken{}
	return func(ctx context.Context, caller *Caller) (string, error) {
		mu.Lock()
		x := tokens[caller.AccessToken]
		if x == nil || x.stale() {
			maps.DeleteFunc(tokens, func(_ string, old *exchangedToken) bool { return old.stale() })
			x = &exchangedToken{}
			x.call = iss.startCall(func() error {
				token, lifetime, err := exchange(context.WithoutCancel(ctx), caller.AccessToken)
				if err != nil {
					logger.Error("cannot exchange the caller's access token for a Temporal token", "subject", caller.Subject, "error", err.Error())
				}
				x.token, x.reuseUntil = token, time.Now().Add(lifetime-expiryMargin)
				return err
			})
			tokens[caller.AccessToken] = x
		}
		mu.Unlock()
		if err := x.wait(ctx); err != nil {
			return "", err
		}
		return x.token, x.err
	}
}

type exchangedToken struct {
	*call
	token      string
	reuseUntil time.Time
}

func (x *exchangedToken) stale() bool {
	return x.isDone() && !time.Now().Before(x.reuseUntil)
}

func clientAssertion(e *config.TokenExchange, issuer string) (string, error) {
	key, err := e.LoadKey()
	if err != nil {
		return "", fmt.Errorf("token_exchange: private_key: %w", err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, nil)
	if err != nil {
		return "", err
	}
	now := time.Now()
	return jwt.Signed(signer).Claims(jwt.Claims{
		Issuer:   e.ClientID,
		Subject:  e.ClientID,
		Audience: jwt.Audience{issuer},
		IssuedAt: jwt.NewNumericDate(now),
		Expiry:   jwt.NewNumericDate(now.Add(assertionLifetime)),
		ID:       uuid.NewString(),
	}).Serialize()
}

func (i *issuer) exchange(ctx context.Context, tokenURL string, form url.Values) (string, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return "", 0, fmt.Errorf("%s: %w", tokenURL, err)
	}
	defer resp.Body.Close()
	var body struct {
		AccessToken      string `json:"access_token"`
		ExpiresIn        any    `json:"expires_in"`
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
	}
	decodeErr := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(&body)
	switch {
	case resp.StatusCode != http.StatusOK:
		err := fmt.Errorf("%s: %s: error %.*q: %.*q", tokenURL, resp.Status, maxLoggedChars, body.Error, maxLoggedChars, body.ErrorDescription)
		if resp.StatusCode == http.StatusTooManyRequests {
			return "", 0, ExchangeRateLimitedError{err, retryAfter(resp.Header.Get("Retry-After"))}
		}
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			return "", 0, ExchangeRefusedError{err}
		}
		return "", 0, err
	case decodeErr != nil:
		return "", 0, fmt.Errorf("%s: response is not a JSON object of at most %d bytes", tokenURL, maxResponseBytes)
	case body.AccessToken == "":
		return "", 0, fmt.Errorf("%s: response has no access_token", tokenURL)
	}
	seconds, _ := body.ExpiresIn.(float64)
	return body.AccessToken, time.Duration(seconds * float64(time.Second)), nil
}

// retryAfter returns the wait that a Retry-After header value asks for, in delta-seconds or as an HTTP date, or 0 if
// the value is neither.
func retryAfter(value string) time.Duration {
	if seconds, err := strconv.Atoi(value); err == nil {
		return max(time.Duration(seconds)*time.Second, 0)
	}
	if t, err := http.ParseTime(value); err == nil {
		return max(time.Until(t), 0)
	}
	return 0
}
