package indexer

import (
	"encoding/hex"
	"errors"
	"math/big"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

func TestPendingHeadSurvivesRestart(t *testing.T) {
	for _, operation := range []string{"historical replay", "catch-up", "partial reorg", "bootstrap"} {
		t.Run(operation, func(t *testing.T) {
			d := openIndexerTestDB(t)
			ctx := t.Context()
			if operation != "bootstrap" {
				synchronize(t, makeIndexer(t, d, &testPeer{tip: 4, work: 400}))
			}
			leader := &testPeer{tip: 6, work: 600}
			lighter := &testPeer{tip: 7, work: 300, fork: 3}
			if operation == "partial reorg" {
				leader.fork = 3
				lighter.fork = 0
			}
			ix := makeIndexer(t, d, leader)
			ix.PageSize = 1
			if operation == "historical replay" {
				if err := ix.Backfill(ctx, 1, 1); err != nil {
					t.Fatal(err)
				}
			} else if more, err := ix.Sync(ctx); err != nil || !more {
				t.Fatalf("partial sync: more=%t err=%v", more, err)
			}
			mid := state(t, d)
			work, ok := new(big.Int).SetString(mid.Pending.Work, 16)
			if mid.Work != "" || mid.VerifiedAt != nil || mid.Quarantined || mid.Pending.Height != 6 || mid.Pending.Hash != hex.EncodeToString(leader.hash(6)) || !ok || work.Cmp(big.NewInt(600)) != 0 {
				t.Fatalf("partial checkpoint lost the selected head or claimed readiness: %+v", mid)
			}
			// New clients and a fresh pool force provenance to come from durable state.
			restarted, err := db.Connect(ctx, indexerTestDSN())
			if err != nil {
				t.Fatal(err)
			}
			defer restarted.Close()
			for _, score := range []uint64{300, 500} {
				copyPeer := &testPeer{tip: lighter.tip, work: score, fork: lighter.fork}
				if _, err = makeIndexer(t, restarted, copyPeer).Sync(ctx); err == nil {
					t.Fatalf("taller fork won on work %d", score)
				}
				if err = makeIndexer(t, restarted, copyPeer).Backfill(ctx, 0, 0); err == nil {
					t.Fatalf("lighter replay accepted at work %d", score)
				}
				if !mid.SameCheckpoint(state(t, d)) {
					t.Fatal("weaker peer changed checkpoint")
				}
			}
			// The selected head can still finish normally with its original work.
			synchronize(t, makeIndexer(t, restarted, leader))
			checkChain(t, d, leader, 0)
			if s := state(t, d); s.Pending != (db.WorkAnchor{}) || s.Work != mid.Pending.Work {
				t.Fatalf("terminal anchor %+v", s)
			}
		})
	}
}

func TestPendingWorkTieNeedsMatchingHead(t *testing.T) {
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 8, work: 600}
	if err := makeIndexer(t, d, p).Backfill(t.Context(), 0, 4); err != nil {
		t.Fatal(err)
	}
	before := state(t, d)
	other := &testPeer{tip: 8, work: 600, fork: 5}
	if _, err := makeIndexer(t, d, other).Sync(t.Context()); !errors.Is(err, nodeclient.ErrConflictingTips) {
		t.Fatalf("tied alternative not refused: %v", err)
	}
	st := state(t, d)
	if !st.Quarantined || st.Pending != before.Pending || st.Hash != before.Hash {
		t.Fatalf("lost pending fork choice %+v", st)
	}
	next := &testPeer{tip: 9, work: 601, fork: 3}
	synchronize(t, makeIndexer(t, d, next))
	checkChain(t, d, next, 0)
}

func TestLegacyImportCannotSwitchBranchesOnHeight(t *testing.T) {
	d := openIndexerTestDB(t)
	ctx := t.Context()
	p := &testPeer{tip: 6, work: 60}
	if err := makeIndexer(t, d, p).Backfill(ctx, 0, 4); err != nil {
		t.Fatal(err)
	}
	// A pre-0013 incomplete database has neither tip work nor pending work.
	if _, err := d.Pool.Exec(ctx, "UPDATE chain_state SET pending_height=0,pending_hash='',pending_work=''"); err != nil {
		t.Fatal(err)
	}
	before := state(t, d)
	if _, err := makeIndexer(t, d, &testPeer{tip: 7, work: 90, fork: 3}).Sync(ctx); err == nil {
		t.Fatal("unanchored competing branch replaced covered rows")
	}
	if s := state(t, d); !s.Quarantined || s.Hash != before.Hash || s.Height != before.Height {
		t.Fatalf("legacy divergence %+v", s)
	}
	synchronize(t, makeIndexer(t, d, p))
	checkChain(t, d, p, 0)
}
