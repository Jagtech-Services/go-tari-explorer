package reconcile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/indexer"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Expose just the header and difficulty streams from a second source.
// Deliver targets in reverse order, with an optional partial transport fault.
type witnessNode struct {
	*archive
	floor, nextFloor uint64
	probes, streams  atomic.Int32
	started, stopped chan struct{}
}

func (p *witnessNode) GetTipInfo(ctx context.Context, req *tg.Empty) (*tg.TipInfoResponse, error) {
	tip, err := p.archive.GetTipInfo(ctx, req)
	tip.Metadata.PrunedHeight = p.floor
	if p.probes.Add(1) > 1 {
		tip.Metadata.PrunedHeight = p.nextFloor
		if p.fault == "changed work" {
			tip.Metadata.AccumulatedDifficulty = []byte{21}
		}
	}
	return tip, err
}

func (p *witnessNode) GetBlocks(*tg.GetBlocksRequest, tg.BaseNode_GetBlocksServer) error {
	p.requests.Add(1)
	return status.Error(codes.Unimplemented, "remote-private-message")
}

func (p *witnessNode) GetNetworkDifficulty(req *tg.HeightRequest, stream tg.BaseNode_GetNetworkDifficultyServer) error {
	if req.StartHeight == 0 {
		return status.Error(codes.InvalidArgument, "genesis")
	}
	attempt := p.streams.Add(1)
	if p.started != nil && attempt == 1 {
		close(p.started)
		<-stream.Context().Done()
		close(p.stopped)
		return stream.Context().Err()
	}
	for h := req.EndHeight; h >= req.StartHeight; h-- {
		if p.fault == "missing target" && h == 2 {
			continue
		}
		d := p.rows[h].Difficulty
		if p.fault == "duplicate target" && h == 2 {
			d = p.rows[1].Difficulty
		}
		if err := stream.Send(d); err != nil {
			return err
		}
		if p.fault == "retry" && attempt == 1 {
			return status.Error(codes.Unavailable, "remote-private-message")
		}
	}
	return nil
}

func witnessFixture(t *testing.T) (*db.DB, Options) {
	t.Helper()
	writer, reader := databases(t)
	if err := writer.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	host := serve(t, fixture(t, ""))
	c, err := nodeclient.New([]string{host})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := indexer.New(c, writer).BackfillToTip(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	return reader, Options{Archive: host, Network: 16, Full: true, BatchSize: 3, AllowSameSource: true}
}

func witnessResult(t *testing.T, text string) witnessReport {
	t.Helper()
	var doc struct {
		Witness *witnessReport `json:"header_witness"`
	}
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &doc); err != nil || doc.Witness == nil {
		t.Fatalf("missing witness summary: %v %s", err, text)
	}
	return *doc.Witness
}

func TestWitnessSourceIdentity(t *testing.T) {
	o := Options{Archive: "127.0.0.1:1888", HeaderWitness: "[::ffff:127.0.0.1]:01888", Independent: true, Full: true, BatchSize: 1}
	if err := o.Validate(nil); err == nil {
		t.Fatal("accepted archive as its own witness")
	}
	o.HeaderWitness = "127.0.0.1:1889"
	if err := o.Validate(nil); err != nil {
		t.Fatal(err)
	}
}

func TestWitnessPrunedCoinbaseDigest(t *testing.T) {
	// Independent vector: height 1,000 encodes as protobuf 18 e8 07.
	// SHA-256 over little-endian length 3, those bytes and five LE64s.
	const digest = "006b23d6f1be544193357bf2a9f8c424a80af63b7575adcb0e9e4e44d2cf27a2"
	header := &tg.BlockHeaderResponse{Header: &tg.BlockHeader{Height: 1000}, Difficulty: math.MaxUint64, Reward: 1<<53 + 1, NumTransactions: 500}
	adjusted := uint64(1<<53 + 7)
	target := &tg.NetworkDifficultyResponse{Height: 1000, Difficulty: 1<<53 + 5, AdjustedDifficulty: &adjusted, NumCoinbases: 500}
	for i := range 500 {
		target.CoinbaseExtras = append(target.CoinbaseExtras, []byte{byte(i), byte(i >> 8)})
	}
	full := nodeclient.VerifiedBlock{Header: header, Difficulty: target}
	for _, tc := range []struct {
		name                      string
		extras                    int
		count, different, reduced uint64
	}{
		{"identical", 500, 500, 0, 0},
		{"partially pruned", 277, 277, 1, 1},
		{"omitted", 0, 0, 1, 1},
		{"noncontiguous", 250, 250, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &headerWitness{archive: sha256.New(), witness: sha256.New(), peer: &nodeclient.Candidate{Tip: &tg.TipInfoResponse{Metadata: &tg.MetaData{PrunedHeight: 1000}}}}
			d := proto.Clone(target).(*tg.NetworkDifficultyResponse)
			d.NumCoinbases, d.CoinbaseExtras = tc.count, d.CoinbaseExtras[:tc.extras]
			if tc.name == "noncontiguous" {
				for i := range d.CoinbaseExtras {
					d.CoinbaseExtras[i] = target.CoinbaseExtras[2*i+1]
				}
			}
			h := proto.Clone(header).(*tg.BlockHeaderResponse)
			ref := witnessRow{header: h, target: d}
			if err := w.compare(t.Context(), 1000, full, ref); err != nil {
				t.Fatal(err)
			}
			r := w.summary()
			if r.PrunedDifferences != tc.different || r.PrunedOmissions != tc.reduced || r.MissingExtras != uint64(500-tc.extras) || r.Digest != digest || r.ArchiveDigest != digest {
				t.Fatalf("pruned evidence mismatch: %+v", r)
			}
			// Pruning can remove coinbases, never kernels or targets.
			h.NumTransactions--
			if err := w.compare(t.Context(), 1000, full, ref); err == nil {
				t.Fatal("accepted changed kernel count")
			}
			h.NumTransactions++
			h.Header.Height++
			if err := w.compare(t.Context(), 1000, full, ref); err == nil {
				t.Fatal("accepted changed header")
			}
			h.Header.Height--
			h.Header.Hash = bytes.Repeat([]byte{0xaf}, 32)
			if err := w.compare(t.Context(), 1000, full, ref); err == nil {
				t.Fatal("accepted changed hash behind pruning boundary")
			}
			h.Header.Hash = nil
			d.Difficulty--
			if err := w.compare(t.Context(), 1000, full, ref); err == nil {
				t.Fatal("accepted adjacent wide target")
			}
			if w.summary().Digest != digest || w.report.Headers != 1 {
				t.Fatal("rejected data changed the digest or count")
			}
		})
	}
}

func TestPrunedHeaderWitness(t *testing.T) {
	d, o := witnessFixture(t)
	clean := &witnessNode{archive: fixture(t, "")}
	// Confirmation depth and estimates vary with tip and requested batch size.
	clean.rows[2].Header.Confirmations++
	clean.rows[2].Difficulty.EstimatedHashRate++
	o.HeaderWitness = serve(t, clean)
	baseline, text := compare(t, d, o, true, true)
	got := witnessResult(t, text)
	if !strings.Contains(text, `"header_witness_running_sha256":"`+got.Digest+`"`) {
		t.Fatal("witness missing from completed batches")
	}
	if !got.Complete || got.Start == nil || got.End == nil || got.Headers != 5 || got.Targets != 4 || got.Kernels != 4 || got.Rewards != baseline.Index.Rewards ||
		got.CoinbasesMatched != 4 || got.PrunedDifferences != 0 || got.PrunedOmissions != 0 || got.Retries != 0 || len(got.Digest) != 64 || got.Digest != got.ArchiveDigest || clean.requests.Load() != 0 ||
		strings.Contains(text, o.HeaderWitness) || !strings.Contains(text, `"type":"header_witness_start"`) {
		t.Fatalf("wrong clean witness report: %+v", got)
	}
	pruned := &witnessNode{archive: fixture(t, "retry"), floor: 1, nextFloor: 2}
	pruned.rows[1].Difficulty.NumCoinbases = 0
	pruned.rows[1].Difficulty.CoinbaseExtras = nil
	pruned.rows[2].Difficulty.NumCoinbases = 0
	pruned.rows[2].Difficulty.CoinbaseExtras = nil
	o.HeaderWitness = serve(t, pruned)
	o.BatchSize = 1
	primary, text := compare(t, d, o, true, true)
	r := witnessResult(t, text)
	if !r.Complete || r.Start == nil || r.End == nil || r.Start.Floor != 1 || r.End.Floor != 2 || r.Headers != 5 || r.Targets != 4 ||
		r.PrunedDifferences != 2 || r.PrunedOmissions != 2 || r.MissingExtras != 2 || r.CoinbasesMatched != 2 || r.FirstDifference != 1 || r.LastDifference != 2 ||
		r.Digest != got.Digest || r.ArchiveDigest != r.Digest || r.Retries != 1 || primary.Retries != 0 || pruned.requests.Load() != 0 {
		t.Fatalf("wrong pruned witness report: %+v", r)
	}
	o.Full = false
	_, text = compare(t, d, o, true, true)
	if r = witnessResult(t, text); !r.Complete || r.Headers != 1 || r.Targets != 0 {
		t.Fatalf("genesis: %+v", r)
	}
	o.From, o.To = 2, 3
	_, text = compare(t, d, o, true, true)
	if r = witnessResult(t, text); !r.Complete || r.Headers != 2 || r.Targets != 2 || r.PrunedDifferences != 1 {
		t.Fatalf("bounded range: %+v", r)
	}
}

func TestWitnessRejectsConflicts(t *testing.T) {
	d, o := witnessFixture(t)
	// Even a LocalNet exception on the archive does not exempt the witness.
	o.AllowUnsyncedLocalNet = true
	for _, fault := range []string{"behind", "fork", "wrong network", "wrong genesis", "unsynced", "work", "checkpoints", "unsupported", "changed work", "wrong time", "missing adjustment",
		"missing target", "duplicate target", "wrong target height", "algorithm", "raw", "adjusted", "header", "missing header", "achieved", "reward", "transactions", "retained count", "retained extras"} {
		t.Run(fault, func(t *testing.T) {
			p := &witnessNode{archive: fixture(t, fault), floor: 1, nextFloor: 1}
			v := p.rows[2]
			switch fault {
			case "wrong target height":
				v.Difficulty.Height = 9
			case "algorithm":
				v.Difficulty.PowAlgo++
			case "raw":
				v.Difficulty.Difficulty++
			case "adjusted":
				*v.Difficulty.AdjustedDifficulty++
			case "header":
				v.Header.Header.Nonce++
			case "missing header":
				delete(p.rows, 2)
			case "achieved":
				v.Header.Difficulty--
			case "transactions":
				v.Header.NumTransactions++
			case "retained count":
				v.Difficulty.NumCoinbases = 0
			case "retained extras":
				v.Difficulty.CoinbaseExtras = nil
			}
			opts := o
			opts.HeaderWitness = serve(t, p)
			_, text := compare(t, d, opts, false, false)
			if r := witnessResult(t, text); r.Complete || r.Retries != 0 || !strings.Contains(text, "header witness") || p.requests.Load() != 0 {
				t.Fatalf("invalid failure summary: %s", text)
			}
		})
	}
}

// Move the witness one step beyond the checkpoint. It then replaces
// that tip while retaining the exact checkpoint and monotone total work.
type changedTip struct{ *witnessNode }

func (p changedTip) ListHeaders(req *tg.ListHeadersRequest, stream tg.BaseNode_ListHeadersServer) error {
	if p.probes.Load() > 1 && req.FromHeight == 5 {
		v := proto.Clone(p.rows[5].Header).(*tg.BlockHeaderResponse)
		v.Header.Nonce++
		_, hash, err := headerHashes(16, v.Header)
		if err != nil {
			return err
		}
		v.Header.Hash = hash[:]
		return stream.Send(v)
	}
	return p.archive.ListHeaders(req, stream)
}
func (p changedTip) GetTipInfo(ctx context.Context, req *tg.Empty) (*tg.TipInfoResponse, error) {
	tip, err := p.witnessNode.GetTipInfo(ctx, req)
	tip.Metadata.AccumulatedDifficulty = []byte{21}
	if p.probes.Load() > 1 {
		h := proto.Clone(p.rows[5].Header.Header).(*tg.BlockHeader)
		h.Nonce++
		_, hash, e := headerHashes(16, h)
		if e != nil {
			return nil, e
		}
		tip.Metadata.BestBlockHash = hash[:]
	}
	return tip, err
}

func TestWitnessLosesAnchor(t *testing.T) {
	d, o := witnessFixture(t)
	p := changedTip{&witnessNode{archive: fixture(t, "")}}
	v := fixture(t, "").rows[4]
	h := v.Header.Header
	h.PrevHash, h.Height, h.KernelMmrSize = h.Hash, 5, 5
	_, hash, err := headerHashes(16, h)
	if err != nil {
		t.Fatal(err)
	}
	h.Hash = hash[:]
	p.tip, p.rows[5] = 5, v
	o.HeaderWitness = serve(t, p)
	_, text := compare(t, d, o, false, false)
	if !strings.Contains(text, "header witness changed") || witnessResult(t, text).Headers != 5 {
		t.Fatalf("wrong end anchor failure: %s", text)
	}
}

// Force the archive to wait for the witness stream, then fail immediately.
// A serialized implementation would time out waiting for the other peer.
type joinedArchive struct {
	*archive
	witnessStarted <-chan struct{}
}

func (a joinedArchive) GetBlocks(_ *tg.GetBlocksRequest, s tg.BaseNode_GetBlocksServer) error {
	select {
	case <-a.witnessStarted:
		return status.Error(codes.InvalidArgument, "remote-private-message")
	case <-s.Context().Done():
		return s.Context().Err()
	}
}

func TestWitnessStreamCancellation(t *testing.T) {
	d, o := witnessFixture(t)
	for _, mode := range []string{"archive failed", "caller canceled"} {
		t.Run(mode, func(t *testing.T) {
			p := &witnessNode{archive: fixture(t, ""), started: make(chan struct{}), stopped: make(chan struct{})}
			opts := o
			opts.HeaderWitness = serve(t, p)
			if mode == "archive failed" {
				opts.Archive = serve(t, joinedArchive{fixture(t, ""), p.started})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var out bytes.Buffer
			done := make(chan error, 1)
			go func() { done <- Compare(ctx, d, opts, nil, &out) }()
			select {
			case <-p.started:
			case <-ctx.Done():
				t.Fatal("witness never started")
			}
			if mode == "caller canceled" {
				cancel()
			}
			err := <-done
			if err == nil || errors.Is(err, context.DeadlineExceeded) || mode == "caller canceled" && !errors.Is(err, context.Canceled) {
				t.Fatalf("unexpected termination: %v", err)
			}
			select {
			case <-p.stopped:
			case <-time.After(time.Second):
				t.Fatal("witness stream left open")
			}
			if r := witnessResult(t, out.String()); r.Complete || r.Retries != 0 || strings.Contains(out.String(), "remote-private-message") {
				t.Fatalf("canceled report: %+v", r)
			}
		})
	}
}

func TestPruningCannotInventCoinbaseExtras(t *testing.T) {
	full := &tg.NetworkDifficultyResponse{NumCoinbases: 4, CoinbaseExtras: [][]byte{{1}, {2}, {3}, {1}}}
	for _, tc := range []struct {
		name   string
		count  uint64
		extras [][]byte
	}{
		{"contradictory count", 4, nil},
		{"increased count", 5, [][]byte{{1}, {2}, {3}, {1}, {2}}},
		{"changed bytes", 4, [][]byte{{1}, {2}, {4}, {1}}},
		{"substitution", 2, [][]byte{{1}, {4}}},
		{"reordered", 2, [][]byte{{3}, {2}}},
		{"repeated", 3, [][]byte{{1}, {1}, {1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &headerWitness{peer: &nodeclient.Candidate{Tip: &tg.TipInfoResponse{Metadata: &tg.MetaData{PrunedHeight: 100}}}}
			partial := &tg.NetworkDifficultyResponse{NumCoinbases: tc.count, CoinbaseExtras: tc.extras}
			if w.coinbases(t.Context(), 91, full, partial) == nil || w.report.PrunedDifferences != 0 {
				t.Fatal("conflicting retained data passed as a pruning omission")
			}
		})
	}
}
