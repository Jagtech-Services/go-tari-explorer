package nodeclient

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"slices"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Tari v6 caps GetBlocks requests at 1,000 heights and does not guarantee
// ordering. Reject oversized and duplicate requests before issuing a call.
const maxRange = 1000

// ErrConflictingTips indicates disagreement between eligible peers about
// canonical history or about the work assigned to the same head.
var ErrConflictingTips = errors.New("nodeclient: conflicting tip observations")

func heightRange(from, to uint64) ([]uint64, error) {
	if from > to || to > math.MaxInt64 || to-from >= maxRange {
		return nil, fmt.Errorf("nodeclient: invalid height range [%d,%d]", from, to)
	}
	out := make([]uint64, to-from+1)
	for i := range out {
		out[i] = from + uint64(i)
	}
	return out, nil
}

func checkHeader(h *tg.BlockHeader) error {
	if h == nil || len(h.Hash) != 32 || len(h.PrevHash) != 32 || h.GetPow() == nil || h.GetPow().GetPowAlgo() > 3 || h.Height > math.MaxInt64 {
		return fmt.Errorf("nodeclient: malformed header at height %d", h.GetHeight())
	}
	return nil
}

// collect handles both streaming transports. The callback extracts an identity,
// the returned slice follows heights exactly, and partial responses never escape.
func collect[T any](heights []uint64, recv func() (T, error), identity func(T) (uint64, error)) ([]T, error) {
	positions := make(map[uint64]int, len(heights))
	for i, h := range heights {
		positions[h] = i
	}
	out := make([]T, len(heights))
	for {
		item, err := recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		h, err := identity(item)
		if err != nil {
			return nil, err
		}
		pos, ok := positions[h]
		if !ok {
			return nil, fmt.Errorf("nodeclient: duplicate or unrequested height %d", h)
		}
		delete(positions, h)
		out[pos] = item
	}
	if len(positions) > 0 {
		return nil, fmt.Errorf("nodeclient: incomplete stream, missing %d of %d heights", len(positions), len(heights))
	}
	return out, nil
}

func checkLink(prev, next *tg.BlockHeader) error {
	if next.Height == prev.Height+1 && !bytes.Equal(prev.Hash, next.PrevHash) {
		return fmt.Errorf("nodeclient: disconnected block at %d", next.Height)
	}
	return nil
}

func blocks(ctx context.Context, client tg.BaseNodeClient, heights []uint64) ([]*tg.Block, error) {
	if len(heights) == 0 || len(heights) > maxRange {
		return nil, fmt.Errorf("nodeclient: invalid block count %d", len(heights))
	}
	hs := slices.Clone(heights)
	slices.Sort(hs)
	if hs[len(hs)-1] > math.MaxInt64 || len(slices.Compact(hs)) != len(hs) {
		return nil, errors.New("nodeclient: duplicate or unsupported height")
	}
	stream, err := client.GetBlocks(ctx, &tg.GetBlocksRequest{Heights: hs}, grpc.MaxCallRecvMsgSize(16*1024*1024))
	if err != nil {
		return nil, err
	}
	out, err := collect(hs, func() (*tg.Block, error) { v, err := stream.Recv(); return v.GetBlock(), err }, func(b *tg.Block) (uint64, error) {
		if b.GetBody() == nil {
			return 0, errors.New("nodeclient: missing block body")
		}
		return b.GetHeader().GetHeight(), checkHeader(b.GetHeader())
	})
	if err != nil {
		return nil, err
	}
	for i := 1; i < len(out); i++ {
		if err := checkLink(out[i-1].Header, out[i].Header); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func listHeaders(ctx context.Context, client tg.BaseNodeClient, heights []uint64) ([]*tg.BlockHeaderResponse, error) {
	stream, err := client.ListHeaders(ctx, &tg.ListHeadersRequest{FromHeight: heights[0], NumHeaders: uint64(len(heights)), Sorting: tg.Sorting_SORTING_ASC})
	if err != nil {
		return nil, err
	}
	out, err := collect(heights, stream.Recv, func(b *tg.BlockHeaderResponse) (uint64, error) {
		return b.GetHeader().GetHeight(), checkHeader(b.GetHeader())
	})
	if err != nil {
		return nil, err
	}
	for i := 1; i < len(out); i++ {
		if err := checkLink(out[i-1].Header, out[i].Header); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ListHeaders returns a complete connected range in ascending order. Its use
// of explicit ASC is important because zero means tip for DESC on the wire.
func (c *Client) ListHeaders(ctx context.Context, from, to uint64) ([]*tg.BlockHeaderResponse, error) {
	heights, err := heightRange(from, to)
	if err != nil {
		return nil, err
	}
	return withFailover(c, ctx, func(ctx context.Context, client tg.BaseNodeClient) ([]*tg.BlockHeaderResponse, error) {
		return listHeaders(ctx, client, heights)
	})
}

func networkDifficulty(ctx context.Context, client tg.BaseNodeClient, from, to uint64) ([]*tg.NetworkDifficultyResponse, error) {
	stream, err := client.GetNetworkDifficulty(ctx, &tg.HeightRequest{StartHeight: from, EndHeight: to})
	if err != nil {
		return nil, err
	}
	var out []*tg.NetworkDifficultyResponse
	for {
		item, err := stream.Recv()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if from > to || uint64(len(out)) > to-from || item.GetHeight() < from || item.GetHeight() > to {
			return nil, fmt.Errorf("nodeclient: unexpected difficulty height %d", item.GetHeight())
		}
		out = append(out, item)
	}
}

// VerifiedBlock combines the two hash-bearing streams with the historical
// height-only difficulty response they bracket. Genesis has no target RPC.
type VerifiedBlock struct {
	Block      *tg.Block
	Header     *tg.BlockHeaderResponse
	Difficulty *tg.NetworkDifficultyResponse
}

// GetVerifiedRange retries the entire read on a fresh peer. It never substitutes
// measurements from a different host into an existing batch. ListHeaders carries
// the same achieved score and emission plus fees as GetHeaderByHash in Tari v6.
func (c *Client) GetVerifiedRange(ctx context.Context, from, to uint64) ([]VerifiedBlock, error) {
	heights, err := heightRange(from, to)
	if err != nil {
		return nil, err
	}
	perHost, total := attemptTimeout, totalTimeout
	if c.borrowed && c.ArchiveTimeout != 0 {
		if c.ArchiveTimeout < 0 || c.ArchiveTimeout > MaxArchiveTimeout {
			return nil, errors.New("nodeclient: invalid archive timeout")
		}
		// A checked candidate always has exactly one pinned connection. Never
		// extend the caller's deadline or a live failover budget.
		perHost, total = c.ArchiveTimeout, c.ArchiveTimeout
	}
	return withBudgets(c, ctx, perHost, total, func(ctx context.Context, client tg.BaseNodeClient) ([]VerifiedBlock, error) {
		batch, err := blocks(ctx, client, heights)
		if err != nil {
			return nil, fmt.Errorf("get blocks: %w", err)
		}
		diffs := make(map[uint64]*tg.NetworkDifficultyResponse, len(heights))
		if to != 0 {
			results, err := networkDifficulty(ctx, client, max(from, 1), to)
			if err != nil {
				return nil, fmt.Errorf("get network difficulty: %w", err)
			}
			for _, v := range results {
				if diffs[v.Height] != nil {
					return nil, fmt.Errorf("duplicate difficulty at %d", v.Height)
				}
				diffs[v.Height] = v
			}
		}
		headers, err := listHeaders(ctx, client, heights)
		if err != nil {
			return nil, fmt.Errorf("list headers: %w", err)
		}
		out := make([]VerifiedBlock, len(batch))
		for i, b := range batch {
			h := b.Header
			info := headers[i]
			if !proto.Equal(h, info.Header) || uint64(info.NumTransactions) != uint64(len(b.Body.Kernels)) {
				return nil, fmt.Errorf("nodeclient: block changed or incomplete at %d", h.Height)
			}
			diff := diffs[h.Height]
			if h.Height != 0 {
				if diff == nil || diff.Difficulty == 0 || diff.PowAlgo != h.Pow.PowAlgo || diff.Timestamp != h.Timestamp || (diff.AdjustedDifficulty != nil && *diff.AdjustedDifficulty == 0) {
					return nil, fmt.Errorf("nodeclient: missing or mismatched difficulty at %d", h.Height)
				}
				if info.Difficulty < diff.Difficulty || diff.AdjustedDifficulty != nil && (*diff.AdjustedDifficulty < diff.Difficulty || info.Difficulty < *diff.AdjustedDifficulty) {
					return nil, fmt.Errorf("nodeclient: inconsistent target or proof score at %d", h.Height)
				}
				if info.Reward == 0 || info.Difficulty == 0 {
					return nil, fmt.Errorf("nodeclient: missing header measurements at %d", h.Height)
				}
				// The height-only RPC also carries all coinbase extras in output
				// order. Compare the bytes before attribution or normalization.
				var extras [][]byte
				for _, output := range b.Body.Outputs {
					if output.GetFeatures().GetOutputType() == uint32(tg.OutputType_COINBASE) {
						extras = append(extras, output.Features.CoinbaseExtra)
					}
				}
				if diff.NumCoinbases != uint64(len(extras)) || !slices.EqualFunc(extras, diff.CoinbaseExtras, bytes.Equal) {
					return nil, fmt.Errorf("nodeclient: conflicting coinbase data at %d", h.Height)
				}
			}
			out[i] = VerifiedBlock{Block: b, Header: info, Difficulty: diff}
		}
		return out, nil
	})
}

// Candidate is a checked peer pinned to one shared connection. Its client is
// borrowed until the owning Client closes. Never keep it across sync cycles.
type Candidate struct {
	*Client
	Tip         *tg.TipInfoResponse
	GenesisHash string
	Network     uint32
	Version     string
	order       int
}

// Work returns total chain difficulty, encoded big endian by the node.
func (p *Candidate) Work() *big.Int {
	return new(big.Int).SetBytes(p.Tip.Metadata.AccumulatedDifficulty)
}

func (c *Client) probe(ctx context.Context, i int, conn *grpc.ClientConn, genesis string) (*Candidate, error) {
	peer := &Client{hosts: []string{c.hosts[i]}, conns: []*grpc.ClientConn{conn}, borrowed: true, ArchiveTimeout: c.ArchiveTimeout}
	client := tg.NewBaseNodeClient(conn)
	version, err := client.GetVersion(ctx, &tg.Empty{})
	if err != nil {
		return nil, fmt.Errorf("get version: %w", err)
	}
	if version.Network > 255 || (c.ExpectedNetwork != nil && *c.ExpectedNetwork != version.Network) {
		return nil, fmt.Errorf("wrong network %d", version.Network)
	}
	tip, err := client.GetTipInfo(ctx, &tg.Empty{})
	if err != nil {
		return nil, fmt.Errorf("get tip: %w", err)
	}
	m := tip.GetMetadata()
	if m == nil || m.BestBlockHeight > math.MaxInt64 || len(m.BestBlockHash) != 32 || m.PrunedHeight > m.BestBlockHeight || len(m.AccumulatedDifficulty) == 0 || len(m.AccumulatedDifficulty) > 64 {
		return nil, errors.New("invalid tip metadata")
	}
	local := c.AllowUnsyncedLocalNet && version.Network == 0x10
	if tip.FailedCheckpoints || tip.BaseNodeState == tg.BaseNodeState_SYNC_FAILED || (!local && (!tip.InitialSyncAchieved || tip.BaseNodeState != tg.BaseNodeState_LISTENING)) {
		return nil, errors.New("node not synchronized or failed checkpoints")
	}
	headers, err := listHeaders(ctx, client, []uint64{0})
	if err != nil {
		return nil, fmt.Errorf("genesis: %w", err)
	}
	gh := hex.EncodeToString(headers[0].Header.Hash)
	if (genesis != "" && gh != genesis) || (m.BestBlockHeight == 0 && !bytes.Equal(headers[0].Header.Hash, m.BestBlockHash)) {
		return nil, errors.New("genesis mismatch")
	}
	if m.BestBlockHeight > 0 {
		head, err := listHeaders(ctx, client, []uint64{m.BestBlockHeight})
		if err != nil {
			return nil, fmt.Errorf("tip header: %w", err)
		}
		if !bytes.Equal(head[0].Header.Hash, m.BestBlockHash) {
			return nil, errors.New("tip metadata disagrees with header")
		}
	}
	p := &Candidate{Client: peer, Tip: tip, GenesisHash: gh, Network: version.Network, Version: version.Version, order: i}
	if p.Work().Sign() == 0 && m.BestBlockHeight > 0 {
		return nil, errors.New("missing accumulated work")
	}
	return p, nil
}

// Candidates probes hosts concurrently so a hung primary cannot consume the
// secondary's RPC budget. Reject ambiguous networks and tied competing heads
// instead of making host order the canonicalization rule.
func (c *Client) Candidates(ctx context.Context, genesis string) ([]*Candidate, error) {
	if c.genesis != "" {
		if genesis != "" && genesis != c.genesis {
			return nil, errors.New("nodeclient: configured genesis differs from database")
		}
		genesis = c.genesis
	}
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	type result struct {
		p   *Candidate
		err error
	}
	ch := make(chan result, len(c.hosts))
	for i := range c.hosts {
		go func() {
			var p *Candidate
			conn, err := c.connAt(i)
			if err == nil {
				p, err = c.probe(ctx, i, conn, genesis)
			}
			if err != nil {
				err = fmt.Errorf("node %d: %w", i+1, err)
			}
			ch <- result{p, err}
		}()
	}
	var candidates []*Candidate
	var errs []error
	for range c.hosts {
		r := <-ch
		if r.err != nil {
			errs = append(errs, r.err)
			continue
		}
		if len(candidates) > 0 && (candidates[0].GenesisHash != r.p.GenesisHash || candidates[0].Network != r.p.Network) {
			return nil, errors.New("nodeclient: ambiguous network identity")
		}
		candidates = append(candidates, r.p)
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("nodeclient: no eligible node: %w", errors.Join(errs...))
	}
	slices.SortFunc(candidates, func(a, b *Candidate) int {
		if n := b.Work().Cmp(a.Work()); n != 0 {
			return n
		}
		return cmp.Compare(a.order, b.order)
	})
	best := candidates[0]
	for _, p := range candidates[1:] {
		sameWork := p.Work().Cmp(best.Work()) == 0
		sameHash := bytes.Equal(p.Tip.Metadata.BestBlockHash, best.Tip.Metadata.BestBlockHash)
		if sameWork != sameHash || sameHash && p.Tip.Metadata.BestBlockHeight != best.Tip.Metadata.BestBlockHeight {
			return nil, ErrConflictingTips
		}
	}
	return candidates, nil
}
