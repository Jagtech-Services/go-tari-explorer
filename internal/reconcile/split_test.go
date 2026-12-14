package reconcile

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A scripted pinned peer for deterministic retry timing and fault injection.
type splitProbe struct {
	*archive
	calls    []string
	body     func(lo, hi uint64, attempt int) error
	metadata func([]*tg.BlockHeaderResponse)
	targets  func([]*tg.NetworkDifficultyResponse)
}

func (s *splitProbe) GetVerifiedRange(_ context.Context, lo, hi uint64) ([]nodeclient.VerifiedBlock, error) {
	key := fmt.Sprintf("body/%d-%d", lo, hi)
	attempt := 1
	for _, prev := range s.calls {
		if key == prev {
			attempt++
		}
	}
	s.calls = append(s.calls, key)
	var rows []nodeclient.VerifiedBlock
	for h := lo; h <= hi; h++ {
		rows = append(rows, s.rows[h])
	}
	// Return rows even on failure to prove they never escape.
	return rows, s.body(lo, hi, attempt)
}

func (s *splitProbe) ListHeaders(_ context.Context, lo, hi uint64) ([]*tg.BlockHeaderResponse, error) {
	s.calls = append(s.calls, fmt.Sprintf("headers/%d-%d", lo, hi))
	var rows []*tg.BlockHeaderResponse
	for h := lo; h <= hi; h++ {
		v := proto.Clone(s.rows[h].Header).(*tg.BlockHeaderResponse)
		v.Confirmations += uint64(len(s.calls))
		rows = append(rows, v)
	}
	if s.metadata != nil {
		s.metadata(rows)
	}
	return rows, nil
}

func (s *splitProbe) GetNetworkDifficulty(_ context.Context, lo, hi uint64) ([]*tg.NetworkDifficultyResponse, error) {
	s.calls = append(s.calls, fmt.Sprintf("targets/%d-%d", lo, hi))
	var rows []*tg.NetworkDifficultyResponse
	for h := hi; h >= lo; h-- {
		v := proto.Clone(s.rows[h].Difficulty).(*tg.NetworkDifficultyResponse)
		v.EstimatedHashRate++
		rows = append(rows, v)
	}
	if s.targets != nil {
		s.targets(rows)
	}
	return rows, nil
}

func timeoutLarge(lo, hi uint64, _ int) error {
	if hi-lo >= 3 {
		return fmt.Errorf("attempt: %w", errors.Join(context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "timed out")))
	}
	return nil
}

func TestSplitArchiveBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &splitProbe{archive: fixture(t, ""), body: timeoutLarge}
		read := archiveRead{peer: s, split: true, interval: time.Second}
		start := time.Now()
		got, err := read.fetch(t.Context(), 0, 3, 0)
		want := []string{"body/0-3", "body/0-3", "body/0-3", "headers/0-3", "body/0-1", "body/2-3", "targets/1-3", "headers/0-3"}
		if err != nil || len(got) != 4 || !slices.Equal(s.calls, want) || read.rpc.splits != 1 || read.rpc.retries != 2 || time.Since(start) != 1750*time.Millisecond {
			t.Fatalf("wrong logical page: %v, %v, %+v", s.calls, err, read.rpc)
		}
		// Reach the maximum possible seven ranges and four successful
		// leaves. Only the original page needs the three extra checks.
		s.calls = nil
		s.body = func(lo, hi uint64, n int) error {
			if lo != hi || n < 3 {
				return context.DeadlineExceeded
			}
			return nil
		}
		read = archiveRead{peer: s, split: true}
		got, err = read.fetch(t.Context(), 1, 4, 0)
		if err != nil || len(got) != 4 || read.rpc.splits != 3 || read.rpc.retries != 14 || len(s.calls) != 24 {
			t.Fatalf("max depth: %v %v", s.calls, err)
		}
		s.calls = nil
		read = archiveRead{peer: s, split: true}
		if rows, err := read.fetch(t.Context(), 0, 4, 0); err == nil || rows != nil || read.rpc.splits != 2 || len(s.calls) != 10 {
			t.Fatalf("split beyond depth two: %v, %v", s.calls, err)
		}
	})
}

func TestSplitEligibility(t *testing.T) {
	timeout := context.DeadlineExceeded
	invalid := errors.New("wrong block hash")
	unavailable := status.Error(codes.Unavailable, "outage")
	for _, tc := range []struct {
		name     string
		enabled  bool
		hi       uint64
		attempts []error
		success  bool
	}{
		{"disabled", false, 3, []error{timeout, timeout, timeout}, false},
		{"single height", true, 0, []error{timeout, timeout, timeout}, false},
		{"third attempt succeeds", true, 3, []error{timeout, timeout, nil}, true},
		{"corrupt stream", true, 3, []error{invalid}, false},
		{"corruption after timeout", true, 3, []error{timeout, invalid}, false},
		{"validation raced deadline", true, 3, []error{errors.Join(timeout, fmt.Errorf("check: %w", invalid))}, false},
		{"unavailable first", true, 3, []error{unavailable, timeout, timeout}, false},
		{"mixed transport", true, 3, []error{timeout, timeout, errors.Join(unavailable, timeout)}, false},
		{"context canceled", true, 3, []error{context.Canceled}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &splitProbe{archive: fixture(t, "")}
				s.body = func(_, _ uint64, n int) error {
					if n > len(tc.attempts) {
						t.Fatal("read beyond terminal failure")
					}
					return tc.attempts[n-1]
				}
				read := archiveRead{peer: s, split: tc.enabled}
				rows, err := read.fetch(t.Context(), 0, tc.hi, 0)
				if len(s.calls) != len(tc.attempts) || read.rpc.splits != 0 || (err == nil) != tc.success || (rows != nil) != tc.success {
					t.Fatalf("calls=%v result=%d err=%v", s.calls, len(rows), err)
				}
			})
		})
	}
}

func TestSplitDiscardsInconsistentPage(t *testing.T) {
	for _, fault := range []string{"cancel after left", "right incomplete", "right timeout", "fork between halves", "changed final header", "changed initial reward", "adjusted", "duplicate", "coinbase"} {
		t.Run(fault, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := &splitProbe{archive: fixture(t, "")}
				s.body = func(lo, hi uint64, n int) error {
					if fault == "cancel after left" && hi == 1 {
						cancel()
					}
					if lo == 2 && fault == "right incomplete" {
						return errors.New("short EOF")
					}
					if lo == 2 && fault == "right timeout" {
						return context.DeadlineExceeded
					}
					return timeoutLarge(lo, hi, n)
				}
				if fault == "fork between halves" {
					// Each subrange and both anchor copies agree individually.
					s.rows[2].Block.Header.PrevHash = make([]byte, 32)
				}
				anchor := 0
				s.metadata = func(rows []*tg.BlockHeaderResponse) {
					anchor++
					if fault == "changed final header" && anchor == 2 {
						rows[3].Header.Nonce--
					}
					if fault == "changed initial reward" && anchor == 1 {
						rows[3].Reward++
					}
				}
				s.targets = func(rows []*tg.NetworkDifficultyResponse) {
					switch fault {
					case "adjusted":
						rows[0].AdjustedDifficulty = nil
					case "duplicate":
						rows[1] = rows[0]
					case "coinbase":
						rows[1].CoinbaseExtras = nil
					}
				}
				read := archiveRead{peer: s, split: true}
				got, err := read.fetch(ctx, 0, 3, 0)
				if err == nil || got != nil || read.rpc.splits == 0 {
					t.Fatalf("accepted partial split: %v, %v", s.calls, err)
				}
				if fault == "cancel after left" && (!errors.Is(err, context.Canceled) || slices.Contains(s.calls, "body/2-3")) {
					t.Fatalf("continued after cancellation: %v", s.calls)
				}
			})
		})
	}
}

// Exercise nodeclient's actual page timeout, including wrapped gRPC errors.
// The optional second branch is internally linked but diverges at the cut.
type denseArchive struct {
	*archive
	fork     *archive
	timeouts atomic.Int32
}

func (a *denseArchive) GetBlocks(req *tg.GetBlocksRequest, s tg.BaseNode_GetBlocksServer) error {
	if len(req.Heights) == 4 {
		a.timeouts.Add(1)
		if err := s.Send(&tg.HistoricalBlock{Block: a.rows[0].Block}); err != nil {
			return err
		}
		if a.fork != nil {
			return status.Error(codes.DeadlineExceeded, "remote-private-message")
		}
		<-s.Context().Done()
		return s.Context().Err()
	}
	if a.fork != nil && req.Heights[0] == 2 {
		return a.fork.GetBlocks(req, s)
	}
	return a.archive.GetBlocks(req, s)
}

func (a *denseArchive) ListHeaders(req *tg.ListHeadersRequest, s tg.BaseNode_ListHeadersServer) error {
	if a.fork != nil && req.FromHeight == 2 && req.NumHeaders == 2 {
		return a.fork.ListHeaders(req, s)
	}
	return a.archive.ListHeaders(req, s)
}

func TestSplitArchivePostgres(t *testing.T) {
	d, o := witnessFixture(t)
	o.BatchSize, o.Prefetch = 4, true
	o.HeaderWitness = serve(t, &witnessNode{archive: fixture(t, "")})
	good, baseline := compare(t, d, o, true, true)
	a := &denseArchive{archive: fixture(t, "")}
	o.Archive, o.ArchiveTimeout, o.SplitOnTimeout = serve(t, a), 250*time.Millisecond, true
	recovered, text := compare(t, d, o, true, true)
	if a.timeouts.Load() != 3 || recovered.Retries != 2 || recovered.Archive.Digest != good.Archive.Digest || witnessResult(t, text).Digest != witnessResult(t, baseline).Digest ||
		strings.Count(text, `"archive_splits":1`) != 2 || strings.Count(text, `"type":"batch"`) != 2 || !strings.Contains(text, `"split_on_timeout":true`) {
		t.Fatalf("unexpected recovered manifest: %s", text)
	}
	f := &denseArchive{archive: fixture(t, ""), fork: fixture(t, "")}
	prev := make([]byte, 32)
	for _, height := range []uint64{2, 3} {
		h := f.fork.rows[height].Block.Header
		h.PrevHash = prev
		_, hash, err := headerHashes(16, h)
		if err != nil {
			t.Fatal(err)
		}
		h.Hash, prev = hash[:], hash[:]
	}
	o.Archive = serve(t, f)
	rejected, text := compare(t, d, o, false, false)
	if rejected.Archive.Blocks != 0 || rejected.Index.Blocks != 0 || witnessResult(t, text).Headers != 0 || !strings.Contains(text, "split archive range failed") || strings.Contains(text, `"type":"batch"`) {
		t.Fatalf("forked recovery entered manifest: %s", text)
	}
}
