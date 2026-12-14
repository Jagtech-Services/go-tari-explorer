// Package repair reconciles existing canonical rows without republishing a block.
package repair

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"slices"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolattr"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

type Field string

const (
	Reward   Field = "reward_micro_minotari"
	Achieved Field = "achieved_difficulty"
	Adjusted Field = "adjusted_difficulty"
	PoolTag  Field = "pool_tag"
)

const bodyPageSize = 20

type source interface {
	ListHeaders(context.Context, uint64, uint64) ([]*tg.BlockHeaderResponse, error)
	GetVerifiedRange(context.Context, uint64, uint64) ([]nodeclient.VerifiedBlock, error)
}

// RunBatch retries a whole observation on another eligible peer, never a
// partial response. Reads are pinned to a genesis checked against the DB.
// A changed checkpoint requires a new snapshot and fresh RPCs.
func RunBatch(ctx context.Context, d *db.DB, client *nodeclient.Client, field Field, from, to uint64, dryRun bool) (int, int, error) {
	for attempt := 0; attempt < 3; attempt++ {
		state, err := d.ChainState(ctx)
		if err != nil {
			return 0, 0, err
		}
		if err := checkRange(state, from, to); err != nil {
			return 0, 0, err
		}
		var peers []source
		if field != PoolTag {
			if client == nil {
				return 0, 0, errors.New("missing repair node")
			}
			candidates, err := client.Candidates(ctx, state.GenesisHash)
			if err != nil {
				return 0, 0, err
			}
			for _, c := range candidates {
				if c.Tip.GetMetadata().GetBestBlockHeight() >= to {
					peers = append(peers, c)
				}
			}
			if len(peers) == 0 {
				return 0, 0, fmt.Errorf("no eligible node covers height %d", to)
			}
		}
		scanned, changed, err := runBatch(ctx, d, state, peers, field, from, to, dryRun)
		if !errors.Is(err, db.ErrStaleChain) {
			return scanned, changed, err
		}
		log.Printf("%s: canonical state changed during [%d,%d], attempt %d", field, from, to, attempt+1)
	}
	return 0, 0, db.ErrStaleChain
}

func checkRange(s db.ChainState, from, to uint64) error {
	if s.Quarantined || !s.Initialized {
		return errors.New("repairs require an initialized, non-quarantined chain")
	}
	if from > to || from < s.Start || to > s.Height {
		return fmt.Errorf("requested [%d,%d] outside indexed interval [%d,%d]", from, to, s.Start, s.Height)
	}
	return nil
}

func runBatch(ctx context.Context, d *db.DB, state db.ChainState, peers []source, field Field, from, to uint64, dryRun bool) (int, int, error) {
	before, err := d.RepairTargets(ctx, from, to, field == PoolTag)
	if err != nil {
		return 0, 0, err
	}
	after := slices.Clone(before)
	if field == PoolTag {
		for i, b := range before {
			tag := poolattr.ResolveCoinbases(b.CoinbaseExtras)
			after[i].PoolTag = nil
			if tag != "" {
				after[i].PoolTag = &tag
			}
		}
	} else {
		if len(peers) == 0 {
			return 0, 0, errors.New("missing eligible repair source")
		}
		var failures []error
		for _, peer := range peers {
			copy(after, before)
			err = observe(ctx, peer, field, after)
			if err == nil {
				break
			}
			failures = append(failures, err)
		}
		if err != nil {
			return 0, 0, errors.Join(failures...)
		}
	}
	changed, err := d.ApplyRepairs(ctx, state, string(field), before, after, dryRun)
	if err != nil {
		return 0, 0, err
	}
	if dryRun && changed > 0 {
		for i, b := range before {
			old, next := display(field, b), display(field, after[i])
			if old != next {
				log.Printf("[dry-run] height=%d hash=%s %s %s -> %s", b.Height, b.Hash, field, old, next)
			}
		}
	}
	return len(before), changed, nil
}

func display(field Field, b db.RepairTarget) string {
	switch field {
	case Reward:
		return fmt.Sprint(b.Reward)
	case Achieved:
		if b.Achieved != nil {
			return fmt.Sprint(*b.Achieved)
		}
	case Adjusted:
		if b.Adjusted != nil {
			return fmt.Sprint(*b.Adjusted)
		}
	case PoolTag:
		if b.PoolTag != nil {
			return fmt.Sprintf("%q", *b.PoolTag)
		}
	}
	return "NULL"
}

// ListHeaders reports both the emission plus fees and achieved score for
// each hash. An output promise may represent only part of the reward, or
// none of it. Historical targets require the additional bracketed read
// because GetNetworkDifficulty does not return a hash.
func observe(ctx context.Context, peer source, field Field, targets []db.RepairTarget) error {
	if len(targets) == 0 {
		return errors.New("missing repair targets")
	}
	if field != Adjusted {
		return observePage(ctx, peer, field, targets, "")
	}
	// A large atomic SQL batch does not require all its block bodies in
	// memory together. Pin all pages to one source, including both sides
	// of each join. On any failure runBatch discards the entire attempt.
	parent := ""
	for page := range slices.Chunk(targets, bodyPageSize) {
		if err := observePage(ctx, peer, field, page, parent); err != nil {
			return err
		}
		parent = page[len(page)-1].Hash
	}
	return nil
}

func observePage(ctx context.Context, peer source, field Field, targets []db.RepairTarget, parent string) error {
	from, to := targets[0].Height, targets[len(targets)-1].Height
	var headers []*tg.BlockHeaderResponse
	var verified []nodeclient.VerifiedBlock
	var err error
	switch field {
	case Reward, Achieved:
		headers, err = peer.ListHeaders(ctx, from, to)
	case Adjusted:
		verified, err = peer.GetVerifiedRange(ctx, from, to)
		for _, v := range verified {
			headers = append(headers, v.Header)
		}
	default:
		return fmt.Errorf("unknown repair field %q", field)
	}
	if err != nil {
		return err
	}
	if len(headers) != len(targets) {
		return fmt.Errorf("incomplete header range [%d,%d]: got %d, expected %d", from, to, len(headers), len(targets))
	}
	for i, info := range headers {
		target := &targets[i]
		h := info.GetHeader()
		if h == nil || h.Height != target.Height || len(h.Hash) != 32 || hex.EncodeToString(h.Hash) != target.Hash ||
			h.Timestamp != target.Timestamp || h.Pow == nil || h.Pow.PowAlgo != target.Algo || poolattr.AlgoFromRaw(target.Algo) == poolattr.PowAlgoUnknown {
			return fmt.Errorf("header mismatch at height %d", target.Height)
		}
		if i == 0 && parent != "" && hex.EncodeToString(h.PrevHash) != parent {
			return fmt.Errorf("disconnected repair page at height %d", h.Height)
		}
		switch field {
		case Reward:
			if (info.Reward == 0) != (h.Height == 0) {
				return fmt.Errorf("invalid reward at height %d", h.Height)
			}
			target.Reward = info.Reward
		case Achieved:
			if info.Difficulty == 0 || info.Difficulty < target.Difficulty || (target.Adjusted != nil && info.Difficulty < *target.Adjusted) {
				return fmt.Errorf("missing or sub-target achieved difficulty at height %d", h.Height)
			}
			target.Achieved = &info.Difficulty
		case Adjusted:
			if h.Height == 0 {
				continue // Genesis has no historical target.
			}
			diff := verified[i].Difficulty
			if diff == nil || diff.Height != h.Height || diff.Timestamp != h.Timestamp || diff.PowAlgo != target.Algo || diff.Difficulty == 0 ||
				diff.Difficulty != target.Difficulty || diff.AdjustedDifficulty == nil || *diff.AdjustedDifficulty < diff.Difficulty ||
				*diff.AdjustedDifficulty > info.Difficulty || (target.Achieved != nil && *target.Achieved < *diff.AdjustedDifficulty) {
				return fmt.Errorf("missing or inconsistent adjusted difficulty at height %d", h.Height)
			}
			target.Adjusted = diff.AdjustedDifficulty
		}
	}
	return nil
}
