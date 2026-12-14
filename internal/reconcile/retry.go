package reconcile

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxRetries = 2

// nodeclient wraps gRPC errors and can join a deadline with a validation
// failure. Only retry if every underlying failure is transient.
func transient(err error) bool {
	return transportFailure(err, true)
}

// Splitting is stricter than retrying. An unavailable peer should not
// receive extra requests. Inspect every leaf of a wrapped or joined error.
func transportFailure(err error, allowUnavailable bool) bool {
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		parts := e.Unwrap()
		for _, part := range parts {
			if !transportFailure(part, allowUnavailable) {
				return false
			}
		}
		return len(parts) > 0
	case interface{ Unwrap() error }:
		return transportFailure(e.Unwrap(), allowUnavailable)
	}
	code := status.Code(err)
	return errors.Is(err, context.DeadlineExceeded) || code == codes.DeadlineExceeded || allowUnavailable && code == codes.Unavailable
}

func pause(ctx context.Context, delay time.Duration) error {
	if delay == 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

// Retries repeat an entire read on the same endpoint, before consuming
// results or moving the digest cursor. Backoff shares the command deadline.
func retryArchive[T any](ctx context.Context, m *manifest, fetch func() (T, error)) (T, error) {
	var zero T
	for i := 0; ; i++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if i > 0 {
			if err := pause(ctx, (250*time.Millisecond)<<(i-1)); err != nil {
				return zero, err
			}
			m.retries++
		}
		result, err := fetch()
		if err == nil {
			return result, nil
		}
		if i == maxRetries || !transient(err) {
			return zero, err
		}
	}
}
