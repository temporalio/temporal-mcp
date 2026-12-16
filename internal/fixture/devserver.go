package fixture

import (
	"context"
	"errors"
	"io"
	"syscall"
	"time"

	"go.temporal.io/sdk/testsuite"
)

// StartDevServer is testsuite.StartDevServer, retried when a connection reset or unexpected EOF cuts off the Temporal
// CLI download. Other errors aren't retried: if the server never becomes ready, the SDK leaves its process running.
func StartDevServer(ctx context.Context, options testsuite.DevServerOptions) (*testsuite.DevServer, error) {
	for attempt := 1; ; attempt++ {
		dev, err := testsuite.StartDevServer(ctx, options)
		cutOff := errors.Is(err, syscall.ECONNRESET) || errors.Is(err, io.ErrUnexpectedEOF)
		if !cutOff || attempt == 3 {
			return dev, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(5 * time.Second):
		}
	}
}
