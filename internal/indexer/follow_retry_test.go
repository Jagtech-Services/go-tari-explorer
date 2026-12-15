package indexer

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

// Hold the first body until the real pinned-page deadline, even though peer
// discovery and the header probe succeed. A new probe sees the advanced head.
func TestFollowRetryDensePage(t *testing.T) {
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 3, work: 30, fault: "tip advanced"}
	budget := make(chan time.Duration, 2)
	p.onBlocks = func(ctx context.Context, _ uint64) error {
		deadline, _ := ctx.Deadline()
		budget <- time.Until(deadline)
		if p.calls.Load() == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	// A pruned standby cannot serve the bootstrap page or claim retry time.
	pruned := &testPeer{tip: 3, work: 30, pruned: 1, fault: "tip advanced"}
	ix := makeIndexer(t, d, p, pruned)
	more, err := ix.Sync(t.Context())
	if err != nil || more || p.calls.Load() != 2 {
		t.Fatalf("sync returned more=%v err=%v with %d reads", more, err, p.calls.Load())
	}
	if first, second := <-budget, <-budget; first <= 0 || first > nodeclient.DefaultArchiveTimeout+100*time.Millisecond || second < DefaultFollowRetryTimeout*3/4 {
		t.Fatalf("unexpected first and retry budgets %v and %v", first, second)
	}
	checkChain(t, d, &testPeer{tip: 4, work: 31}, 0)
	if ix.Node.ArchiveTimeout != 0 || pruned.calls.Load() != 0 || state(t, d).Revision != 1 {
		t.Fatal("retry changed the shared client or published more than once")
	}
}

func stallPage(ctx context.Context, _ uint64) error {
	<-ctx.Done()
	return ctx.Err()
}

// Use a short initial deadline for the remaining cases. The probe and retry
// deadlines still run through the production gRPC and SQL paths.
const shortPage = 200 * time.Millisecond

func stallFirstPage(p *testPeer) {
	p.onBlocks = func(ctx context.Context, first uint64) error {
		if p.calls.Load() == 1 {
			return stallPage(ctx, first)
		}
		return nil
	}
}

func TestFollowRetryPeerOrder(t *testing.T) {
	for _, tc := range []struct {
		name       string
		secondSlow bool
		want       int32
	}{
		{"fast standby before retry", false, 1},
		{"hung primary cannot consume whole retry", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := openIndexerTestDB(t)
			a := &testPeer{tip: 5, work: 50, onBlocks: stallPage}
			b := &testPeer{tip: 5, work: 50}
			if tc.secondSlow {
				stallFirstPage(b)
			}
			ix := makeIndexer(t, d, a, b)
			ix.Node.ArchiveTimeout = shortPage
			ix.FollowRetryTimeout = 4 * time.Second
			if more, err := ix.Sync(t.Context()); err != nil || more {
				t.Fatalf("sync more=%v err=%v", more, err)
			}
			if a.calls.Load() != tc.want || b.calls.Load() != tc.want {
				t.Fatalf("primary calls=%d standby calls=%d", a.calls.Load(), b.calls.Load())
			}
			checkChain(t, d, b, 0)
		})
	}
}

func TestFollowRetryNoPublication(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fault    string
		timeout  time.Duration
		backfill bool
		prepare  func(*Indexer, *testPeer)
		want     int32
	}{
		{name: "disabled", want: 1, prepare: func(ix *Indexer, _ *testPeer) { ix.FollowRetryTimeout = 0 }},
		{name: "backfill", want: 1, backfill: true},
		{name: "invalid first page", want: 1, fault: "missing", prepare: func(_ *Indexer, p *testPeer) { p.onBlocks = nil }},
		{name: "peer unavailable", want: 1, prepare: func(_ *Indexer, p *testPeer) {
			p.onBlocks = func(context.Context, uint64) error { return status.Error(codes.Unavailable, "offline") }
		}},
		{name: "invalid retry", want: 2, fault: "wrong timestamp"},
		{name: "incomplete retry", want: 2, fault: "missing"},
		{name: "persistent timeout", want: 2, timeout: 6 * time.Second, prepare: func(ix *Indexer, p *testPeer) {
			ix.FollowRetryTimeout = 2500 * time.Millisecond
			p.onBlocks = stallPage
		}},
		{name: "short caller deadline", want: 1, timeout: 500 * time.Millisecond, prepare: func(ix *Indexer, _ *testPeer) { ix.Node.ArchiveTimeout = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := openIndexerTestDB(t)
			old := &testPeer{tip: 1, work: 10}
			synchronize(t, makeIndexer(t, d, old))
			before := state(t, d)
			p := &testPeer{tip: 4, work: 40, fault: tc.fault}
			ix := makeIndexer(t, d, p)
			ix.Node.ArchiveTimeout = shortPage
			stallFirstPage(p)
			if tc.prepare != nil {
				tc.prepare(ix, p)
			}
			ctx := t.Context()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}
			var err error
			if tc.backfill {
				err = ix.BackfillToTip(ctx, 2)
			} else {
				_, err = ix.Sync(ctx)
			}
			if err == nil || p.calls.Load() != tc.want || !before.SameCheckpoint(state(t, d)) {
				t.Fatalf("error=%v calls=%d, checkpoint %+v", err, p.calls.Load(), state(t, d))
			}
			if tc.timeout > 0 && (!deadlineError(err) || (tc.want == 2 && ctx.Err() != nil)) {
				t.Fatalf("expected deadline within caller budget, got %v", err)
			}
			checkChain(t, d, old, 0)
		})
	}
}

func TestFollowRetryIgnoresHeaderProbeTimeout(t *testing.T) {
	d := openIndexerTestDB(t)
	synchronize(t, makeIndexer(t, d, &testPeer{tip: 2, work: 20}))
	before := state(t, d)
	var overlap atomic.Int32
	release := make(chan struct{})
	defer close(release)
	p := &testPeer{tip: 4, work: 40, onHeaders: func(first, count uint64) {
		if first == 2 && count == 1 {
			overlap.Add(1)
			<-release
		}
	}}
	if _, err := makeIndexer(t, d, p).Sync(t.Context()); !deadlineError(err) || overlap.Load() != 1 || p.calls.Load() != 0 || !before.SameCheckpoint(state(t, d)) {
		t.Fatalf("overlap calls=%d body reads=%d error=%v", overlap.Load(), p.calls.Load(), err)
	}
}

func TestFollowRetryChecksCurrentWork(t *testing.T) {
	d := openIndexerTestDB(t)
	synchronize(t, makeIndexer(t, d, &testPeer{tip: 1, work: 10}))
	winner := &testPeer{tip: 3, work: 50}
	writer := makeIndexer(t, d, winner)
	p := &testPeer{tip: 4, work: 40, onBlocks: func(ctx context.Context, first uint64) error {
		// The original candidate is now below the durable work bound.
		if _, err := writer.Sync(ctx); err != nil {
			return err
		}
		return stallPage(ctx, first)
	}}
	ix := makeIndexer(t, d, p)
	ix.Node.ArchiveTimeout = time.Second
	if _, err := ix.Sync(t.Context()); err == nil || errors.Is(err, errPageTimeout) || p.calls.Load() != 1 {
		t.Fatalf("lower-work candidate retried or accepted, err=%v calls=%d", err, p.calls.Load())
	}
	checkChain(t, d, winner, 0)
}

func TestFollowRetryRechecksArchivePrefix(t *testing.T) {
	d := openIndexerTestDB(t)
	leader := publicPeer(t, 0, 9, 90, nil)
	leader.pruned = 7
	stallFirstPage(leader)
	archive := publicPeer(t, 0, 6, 60, nil)
	ix := makeIndexer(t, d, leader, archive)
	ix.Node.ArchiveTimeout = shortPage
	if more, err := ix.Sync(t.Context()); err != nil || more || leader.calls.Load() != 2 || archive.calls.Load() != 2 || state(t, d).Revision != 1 {
		t.Fatalf("unexpected suffix recovery more=%v error=%v reads=%d,%d", more, err, leader.calls.Load(), archive.calls.Load())
	}
	checkChain(t, d, leader, 0)
}

func TestFollowRetrySkipsUnjoinablePrefix(t *testing.T) {
	d := openIndexerTestDB(t)
	leader := publicPeer(t, 0, 9, 90, nil)
	leader.pruned = 8
	standby := publicPeer(t, 0, 9, 90, nil)
	standby.pruned = 7
	short := publicPeer(t, 0, 5, 50, nil)

	// Neither selected-head peer has height 6. Preserve the coverage error
	// without attempting a partial read or changing the SQL checkpoint.
	before := state(t, d)
	ix := makeIndexer(t, d, leader, standby, short)
	if _, err := ix.Sync(t.Context()); err == nil || !strings.Contains(err.Error(), "no selected-head peer covers height 6") {
		t.Fatalf("missing coverage error: %v", err)
	}
	if short.calls.Load() != 0 || !before.SameCheckpoint(state(t, d)) {
		t.Fatal("unusable prefix was read or published")
	}

	// An archive ending at 6 can join the standby at 7. It is the only
	// viable prefix and should get the entire remaining retry budget.
	archive := publicPeer(t, 0, 6, 60, nil)
	remaining := make(chan time.Duration, 1)
	archive.onBlocks = func(ctx context.Context, _ uint64) error {
		if archive.calls.Load() == 1 {
			return status.Error(codes.DeadlineExceeded, "slow prefix")
		}
		deadline, _ := ctx.Deadline()
		remaining <- time.Until(deadline)
		return nil
	}
	ix = makeIndexer(t, d, leader, standby, archive, short)
	if more, err := ix.Sync(t.Context()); err != nil || more {
		t.Fatalf("sync more=%v err=%v", more, err)
	}
	if archive.calls.Load() != 2 || short.calls.Load() != 0 || leader.calls.Load() != 0 || standby.calls.Load() != 1 {
		t.Fatalf("unexpected body reads archive=%d short=%d leader=%d standby=%d", archive.calls.Load(), short.calls.Load(), leader.calls.Load(), standby.calls.Load())
	}
	if got := <-remaining; got < DefaultFollowRetryTimeout*3/4 {
		t.Fatalf("unusable archive reduced the retry budget to %v", got)
	}
	checkChain(t, d, leader, 0)
}

func TestFollowRetryRechecksEntireReplacement(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "recovered", true: "failed"}[fail], func(t *testing.T) {
			d := coveredForkDB(t)
			before := state(t, d)
			p := &testPeer{tip: 121, work: 200, fork: 119}
			p.onBlocks = func(ctx context.Context, first uint64) error {
				switch p.calls.Load() {
				case 2:
					return stallPage(ctx, first)
				case 4:
					if fail {
						return errors.New("failed final page")
					}
				}
				return nil
			}
			ix := makeIndexer(t, d, p)
			ix.PageSize = 2
			ix.Node.ArchiveTimeout = shortPage
			more, err := ix.Sync(t.Context())
			if (err != nil) != fail || more || p.calls.Load() != 4 {
				t.Fatalf("more=%v err=%v reads=%d", more, err, p.calls.Load())
			}
			if fail {
				requireOriginalFork(t, d)
				if state(t, d).Revision != before.Revision+1 {
					t.Fatal("expected only the quarantine revision")
				}
				return
			}
			checkChain(t, d, p, 0)
		})
	}
}

func TestFollowRetryShutdown(t *testing.T) {
	d := openIndexerTestDB(t)
	before := state(t, d)
	retrying, stopped := make(chan struct{}), make(chan struct{})
	p := &testPeer{tip: 3, work: 30}
	p.onBlocks = func(ctx context.Context, first uint64) error {
		if p.calls.Load() == 2 {
			close(retrying)
			defer close(stopped)
		}
		return stallPage(ctx, first)
	}
	ix := makeIndexer(t, d, p)
	ix.Node.ArchiveTimeout = shortPage
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- ix.Follow(ctx, time.Minute) }()
	select {
	case <-retrying:
	case <-time.After(5 * time.Second):
		t.Fatal("no retry")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("follower did not stop")
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("pending page did not stop")
	}
	if p.calls.Load() != 2 || !before.SameCheckpoint(state(t, d)) {
		t.Fatal("canceled attempt published or retried")
	}
}

func TestFollowRetryLimits(t *testing.T) {
	for _, d := range []time.Duration{-time.Nanosecond, time.Second, nodeclient.DefaultArchiveTimeout, nodeclient.MaxArchiveTimeout + time.Nanosecond} {
		ix := New(nil, nil)
		ix.FollowRetryTimeout = d
		if _, err := ix.Sync(t.Context()); err == nil {
			t.Errorf("Sync accepted %s", d)
		}
		if err := ix.Follow(t.Context(), time.Second); err == nil {
			t.Errorf("Follow accepted %s", d)
		}
	}
	for _, d := range []time.Duration{0, nodeclient.DefaultArchiveTimeout + time.Nanosecond, DefaultFollowRetryTimeout, nodeclient.MaxArchiveTimeout} {
		if err := ValidateFollowRetryTimeout(d); err != nil {
			t.Errorf("rejected %s: %v", d, err)
		}
	}
}

func TestFollowRetryLastEligiblePeer(t *testing.T) {
	d := openIndexerTestDB(t)
	peers := []*testPeer{{tip: 4, work: 40}, {tip: 4, work: 40}, {tip: 4, work: 40}, {tip: 4, work: 40}}
	for _, p := range peers[:3] {
		p.onBlocks = stallPage
	}
	stallFirstPage(peers[3])
	ix := makeIndexer(t, d, peers...)
	ix.Node.ArchiveTimeout = shortPage
	ix.FollowRetryTimeout = 3 * time.Second
	if more, err := ix.Sync(t.Context()); more || err != nil || peers[3].calls.Load() != 2 {
		t.Fatalf("last peer starved, more=%v err=%v reads=%d", more, err, peers[3].calls.Load())
	}
	checkChain(t, d, peers[3], 0)
}

func TestFollowRetryFailedQuarantine(t *testing.T) {
	d := openIndexerTestDB(t)
	original := &testPeer{tip: 3, work: 30}
	writer := makeIndexer(t, d, original)
	synchronize(t, writer)
	before := state(t, d)
	branch := &testPeer{tip: 4, work: 40, fork: 3}
	branch.onBlocks = func(ctx context.Context, first uint64) error {
		if branch.calls.Load() == 1 {
			// Change the expected revision before quarantine can be written.
			if _, err := writer.Sync(ctx); err != nil {
				return err
			}
			return stallPage(ctx, first)
		}
		return nil
	}
	ix := makeIndexer(t, d, branch)
	ix.Node.ArchiveTimeout = time.Second
	if _, err := ix.Sync(t.Context()); !errors.Is(err, db.ErrStaleChain) || branch.calls.Load() != 1 || state(t, d).Revision != before.Revision+1 {
		t.Fatalf("failed quarantine was masked, err=%v reads=%d", err, branch.calls.Load())
	}
	checkChain(t, d, original, 0)
}

func TestFollowRetryNewForkAtDeadline(t *testing.T) {
	d := openIndexerTestDB(t)
	synchronize(t, makeIndexer(t, d, &testPeer{tip: 1, work: 10}))
	winner := makeIndexer(t, d, &testPeer{tip: 3, work: 30})
	p := &testPeer{tip: 4, work: 40, fork: 2}
	p.onBlocks = func(ctx context.Context, first uint64) error {
		// This was an append until another writer committed a different suffix.
		if p.calls.Load() == 1 {
			if _, err := winner.Sync(ctx); err != nil {
				return err
			}
		}
		return stallPage(ctx, first)
	}
	ix := makeIndexer(t, d, p)
	ix.Node.ArchiveTimeout = time.Second
	ix.FollowRetryTimeout = 2300 * time.Millisecond
	_, err := ix.Sync(t.Context())
	s := state(t, d)
	if !deadlineError(err) || p.calls.Load() != 2 || !s.Quarantined || s.Revision != 3 || s.Height != 3 {
		t.Fatalf("new fork missing its hold, err=%v reads=%d state=%+v", err, p.calls.Load(), s)
	}
}

func deadlineError(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

func TestFollowRetryRPCDeadline(t *testing.T) {
	// gRPC can report DeadlineExceeded before the local context timer
	// fires. Mixed validation errors must still stop that attempt.
	timeout := status.Error(codes.DeadlineExceeded, "stream deadline")
	if errors.Is(pageError(errors.Join(timeout, errors.New("invalid block"))), errPageTimeout) {
		t.Fatal("validation failure marked as a retryable page")
	}
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 4, work: 40}
	p.onBlocks = func(context.Context, uint64) error {
		if p.calls.Load() == 1 {
			return timeout
		}
		return nil
	}
	ix := makeIndexer(t, d, p)
	if more, err := ix.Sync(t.Context()); err != nil || more || p.calls.Load() != 2 {
		t.Fatalf("more=%v err=%v calls=%d", more, err, p.calls.Load())
	}
	checkChain(t, d, p, 0)
}
