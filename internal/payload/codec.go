// The client of codec and redaction servers, which speaks the protocol of the
// Temporal CLI's --codec-endpoint: a POST to the codec endpoint's /decode or /encode
// path, or to the redaction server's URL, with the payloads as
// temporal.api.common.v1.Payloads in proto JSON, the target's namespace in the
// X-Namespace header, and, for a codec, its configured Authorization header and the
// configured passthrough headers of the tool call's HTTP request.

package payload

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"syscall"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/temporalio/temporal-mcp/internal/config"
)

// codecTimeout bounds a codec request: a tool call's own context ends only when its client goes away.
var codecTimeout = 10 * time.Second

// codecClient does not follow redirects, which could carry the Authorization and passthrough headers to another host or to plain HTTP.
var codecClient = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// maxCodecResponse bounds the codec response read into memory, at the Temporal client's limit on a Temporal response.
const maxCodecResponse = 128 << 20

type codec struct {
	kind               string // codec or redaction, as errors name the server
	endpoint           string
	namespace          string
	authorization      func() (string, error) // nil without an authorization header
	passthroughHeaders []config.PassthroughHeader
}

type requestHeaderKey struct{}

// WithRequestHeader returns ctx carrying h, the header of the tool call's HTTP
// request, which codec requests copy their codec's passthrough headers from.
func WithRequestHeader(ctx context.Context, h http.Header) context.Context {
	return context.WithValue(ctx, requestHeaderKey{}, h)
}

// A codecError is a failed codec request. Its reason, which agents see, says what
// went wrong in plain words and names no address, path or response content. Its
// cause, for the log, may name an address or path but never response content; it
// is nil when the reason says it all.
type codecError struct {
	reason string
	cause  error
}

func (e *codecError) Error() string {
	if e.cause == nil {
		return e.reason
	}
	return e.reason + ": " + e.cause.Error()
}

// send posts ps to the server's path, /decode or /encode for a codec and "" for a
// redaction server, and returns the payloads it responds with, in order.
func (c *codec) send(ctx context.Context, path string, ps []*commonpb.Payload) ([]*commonpb.Payload, *codecError) {
	// Proto JSON leaves out an empty list, which some codec servers then fail to read.
	body := []byte(`{"payloads":[]}`)
	if len(ps) > 0 {
		var err error
		if body, err = protojson.Marshal(&commonpb.Payloads{Payloads: ps}); err != nil {
			return nil, &codecError{"the payloads could not be serialized for the " + c.kind + " server", err}
		}
	}
	ctx, cancel := context.WithTimeout(ctx, codecTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+path, bytes.NewReader(body))
	if err != nil {
		return nil, &codecError{urlSetting(c.kind) + " is not a valid URL", err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Namespace", c.namespace)
	if c.authorization != nil {
		v, err := c.authorization()
		if err != nil {
			return nil, &codecError{"the authorization header for the codec server could not be read", err}
		}
		req.Header.Set("Authorization", v)
	}
	in, _ := ctx.Value(requestHeaderKey{}).(http.Header)
	for _, h := range c.passthroughHeaders {
		for _, v := range in.Values(h.Name) {
			req.Header.Add(h.OutgoingName(), v)
		}
	}
	resp, err := codecClient.Do(req)
	if err != nil {
		return nil, &codecError{requestFailure(c.kind, err), err}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		reason := fmt.Sprintf("the %s server responded HTTP %d %s", c.kind, resp.StatusCode, http.StatusText(resp.StatusCode))
		if resp.StatusCode/100 == 3 {
			reason += "; redirects are not followed, so " + urlSetting(c.kind) + " must be the URL the " + c.kind + " server redirects to"
			if path != "" {
				reason += ", without " + path
			}
		}
		return nil, &codecError{reason, nil}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxCodecResponse+1))
	if err != nil {
		return nil, &codecError{"the " + c.kind + " server's response could not be read", err}
	}
	if len(data) > maxCodecResponse {
		return nil, &codecError{"the " + c.kind + " server's response is larger than 128 MiB", nil}
	}
	var out commonpb.Payloads
	// protojson's error quotes the response, which can hold customer data.
	if protojson.Unmarshal(data, &out) != nil {
		return nil, &codecError{"the " + c.kind + " server's response is not a list of payloads", nil}
	}
	if len(out.GetPayloads()) != len(ps) {
		return nil, &codecError{"the " + c.kind + " server returned a different number of payloads than it was sent", fmt.Errorf("got %d, sent %d", len(out.GetPayloads()), len(ps))}
	}
	return out.GetPayloads(), nil
}

// urlSetting names the setting that holds the URL of a server of kind, as errors give it.
func urlSetting(kind string) string {
	if kind == "redaction" {
		return "payload_redaction_server"
	}
	return "the codec endpoint"
}

// requestFailure words a failed request to a server of kind, such as codec, by the
// failure's type alone: err names the URL, and a certificate or DNS error may name hosts.
func requestFailure(kind string, err error) string {
	var timeout interface{ Timeout() bool }
	var invalid x509.CertificateInvalidError
	var errno syscall.Errno
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout():
		return "timed out waiting for the " + kind + " server"
	case errors.As(err, new(x509.UnknownAuthorityError)):
		return "the " + kind + " server's TLS certificate does not chain to a trusted CA"
	case errors.As(err, new(x509.HostnameError)):
		return "the " + kind + " server's TLS certificate is not valid for " + urlSetting(kind) + "'s host"
	case errors.As(err, &invalid) && invalid.Reason == x509.Expired:
		return "the " + kind + " server's TLS certificate has expired or is not yet valid"
	case errors.As(err, new(*tls.CertificateVerificationError)):
		return "the TLS certificate check with the " + kind + " server failed"
	case errors.As(err, new(*net.DNSError)):
		return "could not look up the " + kind + " server's host name"
	case errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE):
		return "the " + kind + " server closed the connection without responding"
	case errors.As(err, &errno):
		// An errno's text, such as connection refused, names no address.
		return "could not connect to the " + kind + " server: " + errno.Error()
	}
	return "the request to the " + kind + " server failed"
}
