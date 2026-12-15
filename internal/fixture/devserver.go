package fixture

import (
	"context"
	"errors"
	"syscall"
	"time"

	"go.temporal.io/sdk/testsuite"
)

// StartDevServer is testsuite.StartDevServer, retried when a connection reset fails the Temporal CLI download. Other
// errors aren't retried: if the server never becomes ready, the SDK leaves its process running.
func StartDevServer(ctx context.Context, options testsuite.DevServerOptions) (*testsuite.DevServer, error) {
	for attempt := 1; ; attempt++ {
		dev, err := testsuite.StartDevServer(ctx, options)
		if !errors.Is(err, syscall.ECONNRESET) || attempt == 3 {
			return dev, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(5 * time.Second):
		}
	}
}
