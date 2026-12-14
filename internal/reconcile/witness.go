package reconcile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"math"
	"math/big"
	"slices"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/protobuf/proto"
)

func (o Options) validateWitness(archive string) error {
	if o.HeaderWitness == "" {
		return nil
	}
	addr, err := endpoint(o.HeaderWitness)
	if err != nil || addr == archive {
		return errors.New("header witness must be a distinct host:port from the archive")
	}
	return nil
}

// Witness comparisons cover only the fields available from both peers. The
// archive still supplies every block body and determines qualification.
type witnessReport struct {
	Endpoint          string      `json:"endpoint_sha256"`
	Genesis           string      `json:"genesis_hash"`
	Start             *peerRecord `json:"start,omitempty"`
	End               *peerRecord `json:"end,omitempty"`
	Headers           uint64      `json:"headers"`
	Targets           uint64      `json:"targets"`
	Kernels           uint64      `json:"kernels"`
	Rewards           string      `json:"rewards_micro_minotari"`
	CoinbasesMatched  uint64      `json:"coinbase_heights_matched"`
	PrunedDifferences uint64      `json:"pruned_coinbase_heights_different"`
	PrunedOmissions   uint64      `json:"pruned_coinbase_heights_reduced"`
	MissingExtras     uint64      `json:"pruned_extras_missing"`
	FirstDifference   uint64      `json:"first_pruned_difference,omitempty"`
	LastDifference    uint64      `json:"last_pruned_difference,omitempty"`
	Digest            string      `json:"sha256"`
	ArchiveDigest     string      `json:"archive_sha256"`
	Retries           uint64      `json:"retries"`
	Complete          bool        `json:"complete"`
}

type headerWitness struct {
	client           *nodeclient.Client
	peer             *nodeclient.Candidate
	checkpoint       db.ChainState
	rpc              manifest // probes and ordered page retry totals
	report           witnessReport
	rewards          big.Int
	archive, witness hash.Hash
}

func (w *headerWitness) summary() witnessReport {
	r := w.report
	r.Retries = w.rpc.retries
	r.Rewards = w.rewards.String()
	r.ArchiveDigest = hex.EncodeToString(w.archive.Sum(nil))
	r.Digest = hex.EncodeToString(w.witness.Sum(nil))
	return r
}

func (m *manifest) startWitness(ctx context.Context, o Options, s db.ChainState, to uint64, last chainLink) error {
	addr, _ := endpoint(o.HeaderWitness)
	c, err := nodeclient.New([]string{"passthrough:///" + addr})
	if err != nil {
		return errors.New("header witness initialization failed")
	}
	// Always require synchronization, even for an exempt LocalNet archive.
	c.ExpectedNetwork = &o.Network
	w := &headerWitness{client: c, checkpoint: s, archive: sha256.New(), witness: sha256.New()}
	m.witness = w
	w.report.Endpoint = fmt.Sprintf("%x", sha256.Sum256([]byte(addr)))
	if err := w.probe(ctx); err != nil {
		c.Close()
		return err
	}
	w.report.Genesis = w.peer.GenesisHash
	tip, err := w.rpc.headerAt(ctx, w.peer, to, s.VerifiedAt)
	if err != nil || tip != last {
		c.Close()
		return errors.New("header witness interval anchor differs")
	}
	start := peerInfo(w.peer)
	w.report.Start = &start
	if err := m.out.Encode(map[string]any{"type": "header_witness_start", "endpoint_sha256": w.report.Endpoint, "genesis_hash": s.GenesisHash, "peer": start}); err != nil {
		c.Close()
		return errors.New("manifest write failed")
	}
	return nil
}

// A witness never supplies bodies. Leave the pruning floor unrestricted,
// while applying the same identity, sync, work and checkpoint checks.
func (w *headerWitness) probe(ctx context.Context) error {
	p, err := w.rpc.probe(ctx, w.client, w.checkpoint, math.MaxUint64)
	if err != nil {
		return errors.New("header witness unavailable or failed checkpoint checks")
	}
	if w.peer != nil {
		prev, now := peerInfo(w.peer), peerInfo(p)
		if now.Version != prev.Version || now.Tip < prev.Tip || now.Floor < prev.Floor ||
			now.Tip == prev.Tip && (now.Hash != prev.Hash || now.Work != prev.Work) ||
			now.Tip > prev.Tip && p.Work().Cmp(w.peer.Work()) <= 0 {
			return errors.New("header witness changed during comparison")
		}
		old, err := w.rpc.headerAt(ctx, p, prev.Tip, nil)
		if err != nil || old.hash != prev.Hash {
			return errors.New("header witness lost its pinned tip")
		}
	}
	w.peer = p
	return nil
}

func (w *headerWitness) finish(ctx context.Context, s db.ChainState, from, to uint64, last chainLink) error {
	previousTip := w.peer.Tip.Metadata.BestBlockHeight
	if err := w.probe(ctx); err != nil {
		return err
	}
	final := peerInfo(w.peer)
	w.report.End = &final
	// probe checked the most recently observed head. A pruning refresh
	// may have advanced that head while the comparison was running.
	if start := w.report.Start; previousTip != start.Tip {
		pinned, err := w.rpc.headerAt(ctx, w.peer, start.Tip, nil)
		if err != nil || pinned.hash != start.Hash {
			return errors.New("header witness lost its initial tip")
		}
	}
	anchor, err := w.rpc.headerAt(ctx, w.peer, to, s.VerifiedAt)
	if err != nil || anchor != last {
		return errors.New("header witness interval changed during comparison")
	}
	targets := to + 1 - max(1, from)
	if w.report.Headers != to-from+1 || w.report.Targets != targets || !bytes.Equal(w.archive.Sum(nil), w.witness.Sum(nil)) {
		return errors.New("header witness coverage or digest mismatch")
	}
	w.report.Complete = true
	return nil
}

type witnessRow struct {
	header *tg.BlockHeaderResponse
	target *tg.NetworkDifficultyResponse
}

func fetchWitness(ctx context.Context, peer *nodeclient.Candidate, lo, hi uint64) ([]witnessRow, error) {
	headers, err := peer.ListHeaders(ctx, lo, hi)
	if err != nil {
		return nil, err
	}
	if len(headers) != int(hi-lo+1) {
		return nil, errors.New("missing headers")
	}
	rows := make([]witnessRow, len(headers))
	for i, h := range headers {
		rows[i].header = h
	}
	if hi == 0 {
		return rows, nil
	}
	targets, err := peer.GetNetworkDifficulty(ctx, max(1, lo), hi)
	if err != nil {
		return nil, err
	}
	if uint64(len(targets)) != hi-max(1, lo)+1 {
		return nil, errors.New("missing targets")
	}
	for _, d := range targets {
		if d == nil || d.Height < max(1, lo) || d.Height > hi || rows[d.Height-lo].target != nil {
			return nil, errors.New("unexpected or duplicate target")
		}
		rows[d.Height-lo].target = d
	}
	return rows, nil
}

// Hashrate estimates depend on the request window. The historical target
// pair and its identity must be exact even when comparing different ranges.
func sameTarget(height uint64, a, b *tg.NetworkDifficultyResponse) bool {
	return a != nil && b != nil && a.Height == height && b.Height == height &&
		a.Timestamp == b.Timestamp && a.PowAlgo == b.PowAlgo && a.Difficulty == b.Difficulty &&
		a.AdjustedDifficulty != nil && b.AdjustedDifficulty != nil && *a.AdjustedDifficulty == *b.AdjustedDifficulty
}

func (w *headerWitness) compare(ctx context.Context, height uint64, v nodeclient.VerifiedBlock, row witnessRow) error {
	a, h := v.Header, row.header
	if h == nil || h.Header == nil || h.Header.Height != height || !proto.Equal(a.Header, h.Header) {
		return fmt.Errorf("header witness block header mismatch at %d", height)
	}
	if h.Difficulty != a.Difficulty || h.Reward != a.Reward || h.NumTransactions != a.NumTransactions {
		return fmt.Errorf("header witness achieved difficulty, reward or kernel count mismatch at %d", height)
	}
	if height > 0 {
		want, got := v.Difficulty, row.target
		if !sameTarget(height, want, got) {
			return fmt.Errorf("header witness target or identity mismatch at %d", height)
		}
		if err := w.coinbases(ctx, height, want, got); err != nil {
			return err
		}
		w.report.Targets++
	}
	if digestHeader(w.archive, a, v.Difficulty) != nil || digestHeader(w.witness, h, row.target) != nil {
		return fmt.Errorf("header witness digest failed at %d", height)
	}
	w.report.Headers++
	w.report.Kernels += uint64(h.NumTransactions)
	w.rewards.Add(&w.rewards, new(big.Int).SetUint64(h.Reward))
	return nil
}

func (w *headerWitness) coinbases(ctx context.Context, height uint64, a, b *tg.NetworkDifficultyResponse) error {
	r := &w.report
	if a.NumCoinbases != uint64(len(a.CoinbaseExtras)) || b.NumCoinbases != uint64(len(b.CoinbaseExtras)) {
		return fmt.Errorf("header witness inconsistent coinbase count at %d", height)
	}
	if slices.EqualFunc(a.CoinbaseExtras, b.CoinbaseExtras, bytes.Equal) {
		r.CoinbasesMatched++
		return nil
	}
	// Tari v6.3.0 prune_to_height prunes *through* the floor. If a
	// long-running scan has caught up to it, first re-observe the boundary.
	if height > w.peer.Tip.Metadata.PrunedHeight {
		if err := w.probe(ctx); err != nil {
			return err
		}
		if height > w.peer.Tip.Metadata.PrunedHeight {
			return fmt.Errorf("header witness retained coinbase mismatch at %d", height)
		}
	}
	// Both nodes sort outputs when rebuilding a historical block. Removing
	// spent outputs preserves the order and multiplicity of the survivors.
	retained := b.CoinbaseExtras
	for _, extra := range a.CoinbaseExtras {
		if len(retained) > 0 && bytes.Equal(extra, retained[0]) {
			retained = retained[1:]
		}
	}
	if len(retained) != 0 {
		return fmt.Errorf("header witness conflicting pruned coinbases at %d", height)
	}
	r.PrunedDifferences++
	if r.FirstDifference == 0 {
		r.FirstDifference = height
	}
	r.LastDifference = height
	r.PrunedOmissions++
	r.MissingExtras += a.NumCoinbases - b.NumCoinbases
	return nil
}

// Hash a deterministic, length-prefixed header followed by five fixed-width
// fields. Confirmations, hashrate estimates and prunable extras are excluded.
func digestHeader(dst hash.Hash, h *tg.BlockHeaderResponse, d *tg.NetworkDifficultyResponse) error {
	buf, err := (proto.MarshalOptions{Deterministic: true}).Marshal(h.Header)
	if err != nil {
		return err
	}
	le := binary.LittleEndian
	dst.Write(le.AppendUint64(nil, uint64(len(buf))))
	dst.Write(buf)
	tail := make([]byte, 0, 5*8)
	for _, v := range [...]uint64{h.Difficulty, h.Reward, uint64(h.NumTransactions), d.GetDifficulty(), d.GetAdjustedDifficulty()} {
		tail = le.AppendUint64(tail, v)
	}
	dst.Write(tail)
	return nil
}
