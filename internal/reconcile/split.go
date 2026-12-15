package reconcile

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/protobuf/proto"
)

// At most seven ranges (one parent, two halves, four quarters), each
// with its normal retry budget. The three whole-window checks never split.
const maxSplitDepth = 2

type archiveSource interface {
	GetVerifiedRange(context.Context, uint64, uint64) ([]nodeclient.VerifiedBlock, error)
	ListHeaders(context.Context, uint64, uint64) ([]*tg.BlockHeaderResponse, error)
	GetNetworkDifficulty(context.Context, uint64, uint64) ([]*tg.NetworkDifficultyResponse, error)
}

// One logical page. All reads use the original pinned archive candidate.
type archiveRead struct {
	peer     archiveSource
	split    bool
	interval time.Duration
	rpc      manifest
}

func (r *archiveRead) fetch(ctx context.Context, lo, hi uint64, depth int) ([]nodeclient.VerifiedBlock, error) {
	allTimeouts := true
	rows, err := retryArchive(ctx, &r.rpc, func() ([]nodeclient.VerifiedBlock, error) {
		part, err := r.peer.GetVerifiedRange(ctx, lo, hi)
		if err != nil && !nodeclient.IsTransportFailure(err, false) {
			allTimeouts = false
		}
		return part, err
	})
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err == nil {
		if len(rows) != int(hi-lo+1) {
			return nil, errors.New("incomplete archive range")
		}
		return rows, nil
	}
	if !r.split || !allTimeouts || lo == hi || depth >= maxSplitDepth {
		return nil, err
	}

	// Bracket all children, including any grandchildren, with a single
	// pair of full-window header reads. No failed attempt supplies rows.
	r.rpc.splits++
	var before []*tg.BlockHeaderResponse
	if depth == 0 {
		before, err = r.headers(ctx, lo, hi)
		if err != nil {
			return nil, err
		}
	}
	mid := lo + (hi-lo)/2
	left, err := r.fetch(ctx, lo, mid, depth+1)
	if err != nil {
		return nil, err
	}
	if err := pause(ctx, r.interval); err != nil {
		return nil, err
	}
	right, err := r.fetch(ctx, mid+1, hi, depth+1)
	if err != nil {
		return nil, err
	}
	rows = append(left, right...)
	if depth == 0 {
		if err := matchSplitHeaders(lo, rows, before); err != nil {
			return nil, err
		}
		// Recheck every height-only measurement at the original request
		// boundaries after collecting bodies and before the final headers.
		if err := r.checkTargets(ctx, lo, hi, rows); err != nil {
			return nil, err
		}
		after, err := r.headers(ctx, lo, hi)
		if err != nil {
			return nil, err
		}
		if err := matchSplitHeaders(lo, rows, after); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

func (r *archiveRead) headers(ctx context.Context, lo, hi uint64) ([]*tg.BlockHeaderResponse, error) {
	return retryArchive(ctx, &r.rpc, func() ([]*tg.BlockHeaderResponse, error) {
		return r.peer.ListHeaders(ctx, lo, hi)
	})
}

// Confirmations can change as the tip advances. Header bytes, proof
// score, reward, kernel count and parent links must survive every cut.
func matchSplitHeaders(lo uint64, rows []nodeclient.VerifiedBlock, headers []*tg.BlockHeaderResponse) error {
	if len(headers) != len(rows) {
		return errors.New("incomplete split header check")
	}
	for i, v := range rows {
		h, observed := v.Block.GetHeader(), headers[i]
		if h == nil || h.Height != lo+uint64(i) || v.Header == nil || observed == nil ||
			!proto.Equal(h, observed.Header) || !proto.Equal(h, v.Header.Header) ||
			observed.Difficulty != v.Header.Difficulty || observed.Reward != v.Header.Reward ||
			observed.NumTransactions != v.Header.NumTransactions ||
			i > 0 && !bytes.Equal(h.PrevHash, rows[i-1].Block.Header.Hash) {
			return errors.New("split header or linkage mismatch")
		}
	}
	return nil
}

func (r *archiveRead) checkTargets(ctx context.Context, lo, hi uint64, rows []nodeclient.VerifiedBlock) error {
	first := max(lo, 1)
	targets, err := retryArchive(ctx, &r.rpc, func() ([]*tg.NetworkDifficultyResponse, error) {
		return r.peer.GetNetworkDifficulty(ctx, first, hi)
	})
	if err != nil {
		return err
	}
	if len(targets) != int(hi-first+1) {
		return errors.New("incomplete split target check")
	}
	seen := make([]bool, len(rows))
	for _, d := range targets {
		if d == nil || d.Height < first || d.Height > hi || seen[d.Height-lo] {
			return errors.New("duplicate or unexpected target")
		}
		seen[d.Height-lo] = true
		want := rows[d.Height-lo].Difficulty
		if !sameTarget(d.Height, want, d) || want.NumCoinbases != d.NumCoinbases ||
			!slices.EqualFunc(want.CoinbaseExtras, d.CoinbaseExtras, bytes.Equal) {
			return errors.New("split target or coinbase mismatch")
		}
	}
	return nil
}
