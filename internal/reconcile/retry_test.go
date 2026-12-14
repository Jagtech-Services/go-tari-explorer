package reconcile

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTransientRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &manifest{}
		start := time.Now()
		tries := 0
		got, err := retryArchive(t.Context(), m, func() (int, error) {
			tries++
			switch tries {
			case 1:
				return -1, fmt.Errorf("peer: %w", errors.Join(status.Error(codes.Unavailable, "offline")))
			case 2:
				return -2, errors.Join(context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "timeout"))
			}
			return 42, nil
		})
		if err != nil || got != 42 || tries != 3 || m.retries != 2 || time.Since(start) != 750*time.Millisecond {
			t.Fatalf("got %d, %v in %d attempts, %d retries over %v", got, err, tries, m.retries, time.Since(start))
		}
		// A deadline that races an integrity failure must not hide the latter.
		for _, err := range []error{errors.Join(context.DeadlineExceeded, errors.New("incomplete")), context.Canceled, status.Error(codes.Internal, "error")} {
			if transient(err) {
				t.Fatalf("unexpected retry on %v", err)
			}
		}
	})
}

func TestPacingConsumesOverallDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if err := pause(ctx, 10*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		m := &manifest{}
		result, err := retryArchive(ctx, m, func() (int, error) {
			return 1, status.Error(codes.Unavailable, "offline")
		})
		if result != 0 || !errors.Is(err, context.DeadlineExceeded) || m.retries != 0 || time.Since(start) != 90*time.Millisecond {
			t.Fatalf("returned partial result or exceeded deadline: %d %v, retries %d", result, err, m.retries)
		}
		if err := pause(ctx, time.Hour); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("pacing ignored context")
		}
	})
}
