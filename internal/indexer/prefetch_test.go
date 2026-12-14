package indexer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestBackfillPrefetchOrdered(t *testing.T) {
	d := openIndexerTestDB(t)
	seen := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	peer := &testPeer{tip: 7, work: 100}
	peer.onBlocks = func(ctx context.Context, first uint64) error {
		if first == 0 {
			select {
			case <-resume:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	peer.onHeaders = func(first, count uint64) {
		if first == 2 && count == 2 {
			once.Do(func() { close(seen) })
		}
	}
	ix := makeIndexer(t, d, peer)
	ix.PageSize = 2
	ix.Prefetch = true
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- ix.BackfillToTip(ctx, 0) }()
	select {
	case <-seen:
		if state(t, d).Initialized {
			t.Fatal("second page published before first")
		}
	case err := <-finished:
		t.Fatalf("first page did not overlap second: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(resume)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if peer.calls.Load() != 4 {
		t.Fatalf("unexpected requests %d", peer.calls.Load())
	}
	checkChain(t, d, peer, 0)
}

func TestBackfillPrefetchCancelsSibling(t *testing.T) {
	d := openIndexerTestDB(t)
	started, stopped := make(chan struct{}), make(chan struct{})
	p := &testPeer{tip: 7, work: 100}
	p.onBlocks = func(ctx context.Context, first uint64) error {
		switch first {
		case 0:
			select {
			case <-started:
				return errors.New("controlled first-page failure")
			case <-ctx.Done():
				return ctx.Err()
			}
		case 2:
			close(started)
			<-ctx.Done()
			close(stopped)
			return ctx.Err()
		}
		return nil
	}
	ix := makeIndexer(t, d, p)
	ix.PageSize = 2
	ix.Prefetch = true
	if err := ix.BackfillToTip(t.Context(), 0); err == nil {
		t.Fatal("missing first page accepted")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("lookahead leaked")
	}
	if state(t, d).Initialized {
		t.Fatal("accepted a disconnected suffix")
	}
}

func TestBackfillPrefetchDiscardsFailure(t *testing.T) {
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 7, work: 100, fault: "missing"}
	ix := makeIndexer(t, d, p)
	ix.PageSize = 2
	ix.Prefetch = true
	if err := ix.BackfillToTip(t.Context(), 0); err == nil {
		t.Fatal("gap in second page accepted")
	}
	s := state(t, d)
	if !s.Initialized || s.Height != 1 || s.Work != "" || s.VerifiedAt != nil || s.Pending.Height != 7 {
		t.Fatalf("lost committed prefix: %+v", s)
	}
	clean := &testPeer{tip: 7, work: 100}
	next := makeIndexer(t, d, clean)
	next.PageSize = 2
	next.Prefetch = true
	if err := next.BackfillToTip(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	checkChain(t, d, clean, 0)
}

func TestPrefetchInvalidatesChangedCandidate(t *testing.T) {
	p := &testPeer{tip: 7, work: 100, fault: "missing"}
	q := &testPeer{tip: 7, work: 101, fork: 2}
	ctx := t.Context()
	first, err := makeIndexer(t, nil, p).Node.Candidates(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	later, err := makeIndexer(t, nil, q).Node.Candidates(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	r := &archiveReader{size: 2, end: 7}
	defer r.close()
	if _, err = r.page(ctx, first[0], 0, 1); err != nil {
		t.Fatal(err)
	}
	<-r.pending.done
	if r.pending.err == nil {
		t.Fatal("expected missing height")
	}
	if _, err = r.page(ctx, later[0], 2, 3); err != nil {
		t.Fatalf("stale observation survived refresh: %v", err)
	}
}

// Only one eligible archive can have speculative work. Follow, fallback,
// the last page after a fresh probe and prepends stay serial.
func TestBackfillPrefetchExclusions(t *testing.T) {
	for _, name := range []string{"disabled", "fallback", "last page", "prepend", "follow", "pruned"} {
		t.Run(name, func(t *testing.T) {
			d := openIndexerTestDB(t)
			ctx := t.Context()
			p := &testPeer{tip: 7, work: 100}
			if name == "last page" {
				p.tip = 3
			}
			if name == "prepend" {
				if err := makeIndexer(t, d, p).Backfill(ctx, 4, 7); err != nil {
					t.Fatal(err)
				}
			}
			start := uint64(0)
			if name == "pruned" {
				p.pruned = 1
				start = 1
			}
			var requests []uint64
			var mu sync.Mutex
			p.onBlocks = func(ctx context.Context, first uint64) error {
				mu.Lock()
				defer mu.Unlock()
				// Count checkpoint revisions, including when the first
				// request has already returned and its page is being verified.
				s, err := d.ChainState(ctx)
				if err != nil {
					return err
				}
				initial := 0
				if name == "prepend" {
					initial = 1
				}
				if s.Revision != uint64(initial+len(requests)) {
					return errors.New("overlapped a serial page")
				}
				requests = append(requests, first)
				return nil
			}
			peers := []*testPeer{p}
			if name == "fallback" {
				peers = append(peers, &testPeer{tip: 7, work: 100, onBlocks: p.onBlocks})
			}
			ix := makeIndexer(t, d, peers...)
			ix.Prefetch = name != "disabled"
			ix.PageSize = 2
			if name == "follow" {
				synchronize(t, ix)
			} else if name == "prepend" {
				if err := ix.Backfill(ctx, 0, 3); err != nil {
					t.Fatal(err)
				}
			} else if err := ix.BackfillToTip(ctx, start); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			want := int((p.tip-start)/2) + 1
			if name == "prepend" {
				want = 2
			}
			if len(requests) != want {
				t.Fatalf("serial reads %v, want %d pages", requests, want)
			}
		})
	}
}
