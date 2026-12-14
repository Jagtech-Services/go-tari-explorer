package indexer

import (
	"context"
	"encoding/hex"
	"errors"
	"sync/atomic"
	"testing"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

func coveredForkDB(t *testing.T) *db.DB {
	t.Helper()
	d := openIndexerTestDB(t)
	if err := makeIndexer(t, d, &testPeer{tip: 120, work: 100}).Backfill(t.Context(), 0, 120); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestForkBoundsAncestorReads(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fork        uint64
		wantWindows int32
	}{
		{"direct parent", 120, 0},
		{"third page", 76, 3},
		{"depth limit", 21, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := coveredForkDB(t)
			var windows atomic.Int32
			var fetching atomic.Bool
			p := &testPeer{tip: 121, work: 101, fork: tc.fork, onBlocks: func(context.Context, uint64) error { fetching.Store(true); return nil }, headerError: func(first, n uint64) error {
				if n > BatchSize {
					return status.Error(codes.DeadlineExceeded, "long header stream")
				}
				if n > 1 && !fetching.Load() {
					windows.Add(1)
				}
				return nil
			}}
			synchronize(t, makeIndexer(t, d, p))
			checkChain(t, d, p, 0)
			if got := windows.Load(); got != tc.wantWindows {
				t.Fatalf("ancestor windows = %d, want %d", got, tc.wantWindows)
			}
		})
	}
}

func TestOverlapHeaderFailover(t *testing.T) {
	for _, tc := range []struct {
		name     string
		backfill bool
		fork     uint64
	}{
		{"follow", false, 0},
		{"backfill", true, 0},
		{"deep replacement", false, 76},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := coveredForkDB(t)
			var failures atomic.Int32
			a := &testPeer{tip: 121, work: 101, fork: tc.fork, headerError: func(first, n uint64) error {
				if tc.fork == 0 && first == 120 || tc.fork != 0 && n > 1 {
					failures.Add(1)
					return status.Error(codes.Unavailable, "header stream stopped")
				}
				return nil
			}}
			b := &testPeer{tip: 121, work: 101, fork: tc.fork}
			ix := makeIndexer(t, d, a, b)
			if tc.backfill {
				if err := ix.BackfillToTip(t.Context(), 121); err != nil {
					t.Fatal(err)
				}
			} else {
				synchronize(t, ix)
			}
			if failures.Load() == 0 {
				t.Fatal("primary did not fail")
			}
			checkChain(t, d, b, 0)
		})
	}
}

func TestForkRejectsLaggingHeaderSource(t *testing.T) {
	d := coveredForkDB(t)
	a := &testPeer{tip: 122, work: 103, fork: 76, headerError: func(first, n uint64) error {
		if n > 1 && first+n <= 120 {
			return status.Error(codes.DeadlineExceeded, "ancestor read stopped")
		}
		return nil
	}}
	b := &testPeer{tip: 121, work: 102, fork: 76}
	if _, err := makeIndexer(t, d, a, b).Sync(t.Context()); err == nil {
		t.Fatal("used lagging peer to authorize rollback")
	}
	requireOriginalFork(t, d)
}

func requireOriginalFork(t *testing.T, d *db.DB) {
	t.Helper()
	s := state(t, d)
	original := (&testPeer{}).hash(120)
	if !s.Quarantined || s.Hash != hex.EncodeToString(original) || s.Height != 120 {
		t.Fatalf("original chain not preserved and quarantined: height=%d hash=%s quarantine=%v", s.Height, s.Hash, s.Quarantined)
	}
	row, err := d.GetBlock(t.Context(), 120)
	if err != nil || row.Hash != s.Hash {
		t.Fatalf("old row changed: %v", err)
	}
	if _, err := d.GetBlock(t.Context(), 121); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("new row visible: %v", err)
	}
}

// The peer can switch to a second, internally consistent branch after
// announcing the fork. The first page may end well before the selected tip.
func TestForkRejectsMovingBranch(t *testing.T) {
	for _, when := range []string{"during ancestor search", "during body fetch"} {
		t.Run(when, func(t *testing.T) {
			d := coveredForkDB(t)
			var moved atomic.Bool
			p := &testPeer{tip: 165, work: 110, fork: 117}
			p.onHeaders = func(first, count uint64) {
				if when == "during ancestor search" && count > 1 && first+count <= 120 {
					moved.Store(true)
				}
			}
			p.onBlocks = func(context.Context, uint64) error {
				if when == "during body fetch" {
					moved.Store(true)
				}
				return nil
			}
			p.customize = func(b *tg.Block) {
				if !moved.Load() || b.Header.Height < p.fork {
					return
				}
				b.Header.Hash[0] = 0xcc
				if b.Header.Height > p.fork {
					b.Header.PrevHash[0] = 0xcc
				}
			}
			if _, err := makeIndexer(t, d, p).Sync(t.Context()); err == nil {
				t.Errorf("switched branch accepted at height %d", state(t, d).Height)
			}
			if !moved.Load() {
				t.Fatal("fixture never switched branches")
			}
			if when == "during ancestor search" && p.calls.Load() != 0 {
				t.Error("downloaded bodies for a disconnected ancestor window")
			}
			requireOriginalFork(t, d)
		})
	}
}

func TestForkRejectsChangedPendingHead(t *testing.T) {
	d := coveredForkDB(t)
	var moved atomic.Bool
	p := &testPeer{tip: 165, work: 110, fork: 117}
	p.onBlocks = func(context.Context, uint64) error { moved.Store(true); return nil }
	p.customize = func(b *tg.Block) {
		if moved.Load() && b.Header.Height == p.tip {
			b.Header.Hash[0] = 0xcc
		}
	}
	if _, err := makeIndexer(t, d, p).Sync(t.Context()); err == nil {
		t.Error("retired old rows using work from a head that changed during fetch")
	}
	requireOriginalFork(t, d)
}

func TestOverlapHeaderFailoverCorroboratesArchive(t *testing.T) {
	d := openIndexerTestDB(t)
	a := &testPeer{tip: 121, work: 101, pruned: 85, headerError: func(first, n uint64) error {
		if n > 1 {
			return status.Error(codes.Unavailable, "leader stream unavailable")
		}
		return nil
	}}
	b := &testPeer{tip: 121, work: 101, pruned: 85}
	c := &testPeer{tip: 110, work: 99}
	if err := makeIndexer(t, d, a, b, c).BackfillToTip(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	checkChain(t, d, b, 0)
	if c.calls.Load() == 0 {
		t.Fatal("fixture did not read archive")
	}
}
