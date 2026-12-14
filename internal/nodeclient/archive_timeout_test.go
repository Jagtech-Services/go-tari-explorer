package nodeclient

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
)

// Capture the actual request deadline at the outbound gRPC boundary. The
// in-process fake handles identity, tip and header probes normally.
func TestArchiveTimeoutIsLimitedToPinnedBodyReads(t *testing.T) {
	c, cleanup := startFakeServer(t, &fakeBaseNodeServer{})
	defer cleanup()
	c.ArchiveTimeout = 15 * time.Second
	var budget time.Duration
	c.opts = append(c.opts, grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if strings.HasSuffix(method, "/GetBlocks") {
			deadline, ok := ctx.Deadline()
			if !ok {
				return nil, errors.New("missing deadline")
			}
			budget = time.Until(deadline)
			return nil, errors.New("observed deadline")
		}
		return streamer(ctx, desc, conn, method, opts...)
	}))
	peers, err := c.Candidates(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	peer := peers[0].Client
	check := func(ctx context.Context, client *Client, read func(context.Context, *Client) error, lo, hi time.Duration) {
		t.Helper()
		budget = 0
		if err := read(ctx, client); err == nil || !strings.Contains(err.Error(), "observed deadline") || budget <= lo || budget > hi {
			t.Fatalf("got budget=%s error=%v, want (%s,%s]", budget, err, lo, hi)
		}
	}
	verified := func(ctx context.Context, c *Client) error { _, err := c.GetVerifiedRange(ctx, 1, 2); return err }
	ordinary := func(ctx context.Context, c *Client) error { _, err := c.GetBlockByHeight(ctx, []uint64{1}); return err }
	check(t.Context(), peer, verified, 10*time.Second, c.ArchiveTimeout)
	check(t.Context(), c, verified, 0, attemptTimeout)
	check(t.Context(), peer, ordinary, 0, attemptTimeout)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	check(ctx, peer, verified, 0, time.Second)
	peer.ArchiveTimeout = 0
	check(t.Context(), peer, verified, 0, attemptTimeout)
	for _, d := range []time.Duration{-time.Second, MaxArchiveTimeout + time.Nanosecond} {
		peer.ArchiveTimeout = d
		if err := verified(t.Context(), peer); err == nil || !strings.Contains(err.Error(), "invalid archive timeout") {
			t.Fatalf("timeout %s error %v", d, err)
		}
	}
}
