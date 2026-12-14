package indexer

import (
	"bytes"
	"encoding/hex"
	"math/big"
	"strings"
	"sync/atomic"
	"testing"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

func TestLaggingArchiveCoversHistoryOnly(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		leader, floor, archive, end uint64
	}{
		{"historical page", 35, 8, 34, 19},
		{"archive ends at page boundary", 9, 7, 6, 6},
		{"leader completes page", 9, 7, 6, 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := openIndexerTestDB(t)
			leader := publicPeer(t, 38, tc.leader, 600, nil)
			leader.pruned = tc.floor
			archive := publicPeer(t, 38, tc.archive, 500, nil)
			var anchors atomic.Int32
			leader.onHeaders = func(first, count uint64) {
				if first == 0 && count == min(tc.archive, tc.end)+1 {
					anchors.Add(1)
				}
			}
			ix := makeIndexer(t, d, archive, leader)
			if err := ix.Backfill(t.Context(), 0, tc.end); err != nil {
				t.Fatal(err)
			}
			s := state(t, d)
			if !s.Initialized || s.Height != tc.end || s.Revision != 1 || anchors.Load() != 1 || archive.calls.Load() != 1 {
				t.Fatalf("unverified prefix or multiple commits: %+v, anchors=%d archive calls=%d", s, anchors.Load(), archive.calls.Load())
			}
			if tc.end < tc.leader {
				work, ok := new(big.Int).SetString(s.Pending.Work, 16)
				if s.Work != "" || s.VerifiedAt != nil || !ok || work.Uint64() != leader.work ||
					s.Pending.Height != tc.leader || s.Pending.Hash != hex.EncodeToString(leader.hash(tc.leader)) {
					t.Fatalf("historical page lost its leader or renewed readiness: %+v", s)
				}
			}
			synchronize(t, ix)
			checkChain(t, d, leader, 0)
			work, ok := new(big.Int).SetString(state(t, d).Work, 16)
			if !ok || work.Uint64() != leader.work || leader.calls.Load() != 1 {
				t.Fatalf("expected leader body and work, got %v and %d calls", work, leader.calls.Load())
			}
		})
	}
}

func TestLaggingArchiveRejectsIncompleteJoin(t *testing.T) {
	d := openIndexerTestDB(t)
	for _, fault := range []string{"gap", "archive fork", "missing target", "suffix unavailable", "wrong parent", "kernel delta", "output growth", "wrong historical header"} {
		t.Run(fault, func(t *testing.T) {
			leader := publicPeer(t, 0, 9, 90, func(b *tg.Block) {
				if b.Header.Height != 7 {
					return
				}
				switch fault {
				case "wrong parent":
					b.Header.PrevHash[0]++
				case "kernel delta":
					b.Header.KernelMmrSize++
				case "output growth":
					b.Header.OutputMmrSize++
				}
			})
			leader.pruned = 7
			archive := publicPeer(t, 0, 6, 60, func(b *tg.Block) {
				if fault == "wrong historical header" && b.Header.Height == 3 {
					b.Header.Nonce++
				}
			})
			switch fault {
			case "gap":
				leader.pruned = 8
			case "archive fork":
				archive.fork = 4
			case "missing target":
				archive.fault = "no target"
			case "suffix unavailable":
				leader.fault = "no target"
			}
			_, err := makeIndexer(t, d, leader, archive).Sync(t.Context())
			if err == nil || state(t, d).Initialized {
				t.Fatalf("incomplete range published: %v", err)
			}
			if fault == "gap" && archive.calls.Load() != 0 {
				t.Fatal("fetched an impossible range")
			}
			if (fault == "wrong parent" || fault == "kernel delta" || fault == "output growth" || fault == "suffix unavailable") && leader.calls.Load() != 1 {
				t.Fatalf("never reached the suffix: %v", err)
			}
		})
	}
}

func TestLaggingArchiveCannotReplaceSuffix(t *testing.T) {
	d := openIndexerTestDB(t)
	old := &testPeer{tip: 6, work: 60}
	synchronize(t, makeIndexer(t, d, old))
	leader := &testPeer{tip: 9, work: 90, fork: 3, pruned: 7}
	archive := &testPeer{tip: 7, work: 70, fork: 3}
	_, err := makeIndexer(t, d, leader, archive).Sync(t.Context())
	s := state(t, d)
	if err == nil || !s.Quarantined || s.Height != old.tip || s.Hash != hex.EncodeToString(old.hash(old.tip)) || archive.calls.Load() != 0 {
		t.Fatalf("lagging peer supplied a replacement: %+v, %v", s, err)
	}
}

func TestPublicOutputGrowthFromSparsePredecessor(t *testing.T) {
	d := openIndexerTestDB(t)
	for _, tc := range []struct {
		network uint32
		first   uint64
	}{
		{0, 1}, {0, 15_000}, {0, 95_000}, {0, 350_000},
		{38, 1}, {38, 52_000}, {38, 82_000}, {38, 860_000},
	} {
		bad := publicPeer(t, tc.network, tc.first, 100, func(b *tg.Block) {
			if b.Header.Height == tc.first {
				b.Header.OutputMmrSize++
			}
		})
		ix := makeIndexer(t, d, bad)
		ix.BootstrapHeight = tc.first
		if _, err := ix.Sync(t.Context()); err == nil || !strings.Contains(err.Error(), "output SMT size") || state(t, d).Initialized {
			t.Fatalf("network %d height %d: missing output undetected: %v", tc.network, tc.first, err)
		}
	}
	// The output tree counts live leaves. A net decline is normal.
	p := publicPeer(t, 38, 2, 100, func(b *tg.Block) {
		if b.Header.Height == 2 {
			b.Header.OutputMmrSize -= 5
		}
	})
	ix := makeIndexer(t, d, p)
	ix.BootstrapHeight = 1
	synchronize(t, ix)
	checkChain(t, d, p, 1)
}

func TestRejectMalformedKernelIdentifiers(t *testing.T) {
	d := openIndexerTestDB(t)
	for _, field := range []string{"hash", "excess", "signature", "nonce"} {
		for _, length := range []int{0, 31, 33} {
			p := &testPeer{tip: 1, work: 100, customize: func(b *tg.Block) {
				if b.Header.Height == 0 {
					return
				}
				k := b.Body.Kernels[0]
				bad := bytes.Repeat([]byte{1}, length)
				switch field {
				case "hash":
					k.Hash = bad
				case "excess":
					k.Excess = bad
				case "signature":
					k.ExcessSig.Signature = bad
				case "nonce":
					k.ExcessSig.PublicNonce = bad
				}
			}}
			_, err := makeIndexer(t, d, p).Sync(t.Context())
			if err == nil || !strings.Contains(err.Error(), "incomplete kernel") || state(t, d).Initialized {
				t.Fatalf("accepted %s length %d: %v", field, length, err)
			}
		}
	}
}

func TestLaggingArchiveCompletesOnSameHeadStandby(t *testing.T) {
	for _, tc := range []struct {
		name         string
		floor, calls uint64
	}{
		{"primary pruned one block too far", 8, 0},
		{"primary suffix unavailable", 7, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := openIndexerTestDB(t)
			a := publicPeer(t, 0, 9, 90, nil)
			a.pruned, a.fault = tc.floor, "no target"
			b := publicPeer(t, 0, 9, 90, nil)
			b.pruned = 7
			archive := publicPeer(t, 0, 6, 60, nil)
			synchronize(t, makeIndexer(t, d, a, b, archive))
			if uint64(a.calls.Load()) != tc.calls || b.calls.Load() != 1 || archive.calls.Load() != 1 {
				t.Fatalf("primary calls=%d standby=%d archive=%d", a.calls.Load(), b.calls.Load(), archive.calls.Load())
			}
			checkChain(t, d, b, 0)
		})
	}
}
