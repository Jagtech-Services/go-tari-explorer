// Package indexer publishes a contiguous, hash-linked projection of one Tari
// network. RPC work happens before an atomic, revision-checked SQL publication.
package indexer

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math"
	"math/big"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolattr"
)

const (
	BatchSize            = 20
	DefaultMaxReorgDepth = 100
	MaxReorgDepthLimit   = 1000
)

// BootstrapHeight only applies when following an empty database. An existing
// coverage floor moves only on a contiguous historical backfill.
type Indexer struct {
	Node            *nodeclient.Client
	DB              *db.DB
	GenesisHash     string
	BootstrapHeight uint64
	MaxReorgDepth   uint64
}

func New(node *nodeclient.Client, database *db.DB) *Indexer {
	return &Indexer{Node: node, DB: database, MaxReorgDepth: DefaultMaxReorgDepth}
}

func (ix *Indexer) peers(ctx context.Context, s db.ChainState) ([]*nodeclient.Candidate, error) {
	if !s.Initialized && s.Quarantined {
		return nil, errors.New("indexer: unverified legacy history requires a fresh shadow database")
	}
	genesis := ix.GenesisHash
	if s.Initialized {
		if genesis != "" && genesis != s.GenesisHash {
			return nil, errors.New("indexer: configured genesis differs from database")
		}
		genesis = s.GenesisHash
	}
	return ix.Node.Candidates(ctx, genesis)
}

// Backfill permits appending, prepending or refreshing a contiguous range. It
// never authorizes replacing a fork. Each committed page remains connected
// even when a long historical import is interrupted halfway through.
func (ix *Indexer) Backfill(ctx context.Context, from, to uint64) error {
	return ix.backfill(ctx, from, to, false)
}

// BackfillToTip selects the tip using the same peer policy as Follow.
func (ix *Indexer) BackfillToTip(ctx context.Context, from uint64) error {
	return ix.backfill(ctx, from, 0, true)
}

func (ix *Indexer) backfillPeers(ctx context.Context, s db.ChainState) ([]*nodeclient.Candidate, error) {
	peers, err := ix.peers(ctx, s)
	if err != nil {
		return nil, err
	}
	head := peers[0].Tip.Metadata.BestBlockHeight
	if s.Initialized && head < s.Height {
		return nil, errors.New("indexer: backfill peer behind verified tip")
	}
	if s.Initialized {
		if err := checkWork(s, peers[0]); err != nil {
			return nil, err
		}
		anchor, err := peers[0].ListHeaders(ctx, s.Height, s.Height)
		if err != nil {
			return nil, err
		}
		if hex.EncodeToString(anchor[0].Header.Hash) != s.Hash {
			return nil, errors.New("indexer: backfill peer on a different branch, reconcile in follow mode")
		}
	}
	return peers, nil
}

func (ix *Indexer) backfill(ctx context.Context, from, to uint64, tip bool) error {
	s, err := ix.DB.ChainState(ctx)
	if err != nil {
		return err
	}
	if s.Quarantined {
		return fmt.Errorf("indexer: quarantined: %s", s.Reason)
	}
	peers, err := ix.backfillPeers(ctx, s)
	if err != nil {
		return err
	}
	head := peers[0].Tip.Metadata.BestBlockHeight
	if tip {
		to = head
	}
	if from > to || to >= math.MaxInt64 || to > head {
		return fmt.Errorf("indexer: invalid backfill range [%d,%d] at tip %d", from, to, head)
	}
	if s.Initialized && (from > s.Height+1 || to+1 < s.Start) {
		return errors.New("indexer: backfill would leave a gap")
	}
	// A backfill targets a fixed interval. Refresh eligibility periodically
	// and before the final page so a long import cannot renew readiness using
	// an old tip observation. Never silently adopt another writer's checkpoint.
	observed := time.Now()
	advance := func(final bool) error {
		revision := s.Revision
		next, err := ix.DB.ChainState(ctx)
		if err != nil {
			return err
		}
		if next.Quarantined || next.Revision != revision+1 {
			return db.ErrStaleChain
		}
		s = next
		if final || time.Since(observed) >= 15*time.Second {
			peers, err = ix.backfillPeers(ctx, s)
			if err != nil {
				return err
			}
			if peers[0].Tip.Metadata.BestBlockHeight < to {
				return errors.New("indexer: backfill peer no longer covers requested interval")
			}
			observed = time.Now()
		}
		return nil
	}
	// A prepend must walk backwards from the covered interval, while rows
	// within a page still arrive in ascending order.
	if s.Initialized && from < s.Start {
		originalStart := s.Start
		end := s.Start
		for end > from {
			first := end - min(end-from, BatchSize)
			if err := ix.publish(ctx, s, peers, first, end-1, nil); err != nil {
				return err
			}
			end = first
			if end == from && to < originalStart {
				return nil
			}
			if err := advance(end-from <= BatchSize); err != nil {
				return err
			}
			if s.Start != first {
				return db.ErrStaleChain
			}
		}
		from = originalStart
	}
	for from <= to {
		last := min(to, from+BatchSize-1)
		if err := ix.publish(ctx, s, peers, from, last, nil); err != nil {
			return err
		}
		from = last + 1
		if from <= to {
			if err := advance(to-from < BatchSize); err != nil {
				return err
			}
		}
	}
	return nil
}

// A fully observed tip has immutable cumulative work. A lagging peer may
// reappear after a heavier fork has disappeared, so require positive evidence
// of progress before releasing a disputed checkpoint.
func checkWork(s db.ChainState, peer *nodeclient.Candidate) error {
	if s.Work == "" {
		return nil
	}
	previous, ok := new(big.Int).SetString(s.Work, 16)
	if !ok {
		return errors.New("indexer: invalid stored cumulative difficulty")
	}
	m := peer.Tip.Metadata
	same := m.BestBlockHeight == s.Height && hex.EncodeToString(m.BestBlockHash) == s.Hash
	cmp := peer.Work().Cmp(previous)
	if cmp == 0 && !same || cmp > 0 && same {
		return nodeclient.ErrConflictingTips
	}
	if cmp < 0 || s.Quarantined && cmp == 0 {
		return errors.New("indexer: insufficient accumulated work to establish a canonical tip")
	}
	return nil
}

// Sync verifies the indexed tip even at equal height and commits one page,
// or one complete reorg. More is true while the follower should catch up
// immediately. Each retry starts with a fresh peer and checkpoint observation.
func (ix *Indexer) Sync(ctx context.Context) (more bool, err error) {
	if ix.MaxReorgDepth > MaxReorgDepthLimit {
		return false, fmt.Errorf("indexer: reorg depth exceeds %d", MaxReorgDepthLimit)
	}
	s, err := ix.DB.ChainState(ctx)
	if err != nil {
		return false, err
	}
	peers, err := ix.peers(ctx, s)
	if err != nil {
		if s.Initialized && errors.Is(err, nodeclient.ErrConflictingTips) {
			return false, ix.hold(ctx, s, err)
		}
		return false, err
	}
	peer := peers[0]
	tip := peer.Tip.Metadata
	best := tip.BestBlockHeight
	if best >= math.MaxInt64 {
		return false, errors.New("indexer: unsupported tip height")
	}
	from := ix.BootstrapHeight
	if !s.Initialized {
		if from > best {
			return false, fmt.Errorf("indexer: bootstrap height %d above tip %d", from, best)
		}
	} else {
		if err := checkWork(s, peer); err != nil {
			if errors.Is(err, nodeclient.ErrConflictingTips) {
				return false, ix.hold(ctx, s, err)
			}
			return false, err
		}
		if best == s.Height && hex.EncodeToString(tip.BestBlockHash) == s.Hash {
			return false, ix.DB.Publish(ctx, s, nil, nil, peer.GenesisHash, hex.EncodeToString(tip.AccumulatedDifficulty))
		}
		if best < s.Start {
			return false, ix.hold(ctx, s, errors.New("indexer: tip below verified coverage"))
		}
		overlap := min(best, s.Height)
		headers, err := peer.ListHeaders(ctx, overlap, overlap)
		if err != nil {
			return false, err
		}
		observed := hex.EncodeToString(headers[0].Header.Hash)
		if overlap == best && observed != hex.EncodeToString(tip.BestBlockHash) {
			return false, errors.New("indexer: peer tip changed during verification")
		}
		if best < s.Height {
			local, err := ix.DB.GetBlock(ctx, best)
			if err != nil {
				return false, err
			}
			if observed == local.Hash {
				return false, errors.New("indexer: lagging peer cannot truncate the covered chain")
			}
		}
		if best < s.Height || observed != s.Hash {
			// Shorter branches and replacements at equal height require a strict
			// work advantage. A partial catch-up has no comparable tip score.
			if best <= s.Height && s.Work == "" {
				return false, ix.hold(ctx, s, errors.New("indexer: no comparable work for competing branch"))
			}
			fork, err := ix.forkStart(ctx, s, peer, overlap)
			if err != nil {
				return false, ix.hold(ctx, s, err)
			}
			last := min(best, s.Height+BatchSize)
			if err := ix.publish(ctx, s, peers, fork, last, &fork); err != nil {
				return false, ix.hold(ctx, s, err)
			}
			log.Printf("indexer: replaced canonical suffix from=%d old_tip=%d new_tip=%d", fork, s.Height, last)
			return last < best, nil
		}
		from = s.Height + 1
	}
	last := min(best, from+BatchSize-1)
	if err := ix.publish(ctx, s, peers, from, last, nil); err != nil {
		return false, err
	}
	return last < best, nil
}

func (ix *Indexer) hold(ctx context.Context, s db.ChainState, cause error) error {
	// Keep external RPC and SQL errors out of the public readiness status.
	if s.Quarantined {
		return cause
	}
	return errors.Join(cause, ix.DB.Quarantine(ctx, s, "Unresolved canonical chain divergence"))
}

func (ix *Indexer) forkStart(ctx context.Context, s db.ChainState, p *nodeclient.Candidate, overlap uint64) (uint64, error) {
	floor := max(s.Start, s.Height-min(s.Height, ix.MaxReorgDepth))
	if floor < overlap {
		headers, err := p.ListHeaders(ctx, floor, overlap-1)
		if err != nil {
			return 0, err
		}
		for i := len(headers) - 1; i >= 0; i-- {
			h := headers[i].Header
			local, err := ix.DB.GetBlock(ctx, h.Height)
			if err != nil {
				return 0, err
			}
			if local.Hash == hex.EncodeToString(h.Hash) {
				return h.Height + 1, nil
			}
		}
	}
	return 0, fmt.Errorf("indexer: no common ancestor inside coverage and reorg limit %d", ix.MaxReorgDepth)
}

// publish retries a complete range on another eligible peer advertising the
// same head. Neither a partial response nor a successful enrichment can be
// reused across host changes. SQL errors are never treated as peer failures.
func (ix *Indexer) publish(ctx context.Context, s db.ChainState, peers []*nodeclient.Candidate, first, last uint64, truncate *uint64) error {
	var errs []error
	head := peers[0].Tip.Metadata
	for _, peer := range peers {
		m := peer.Tip.Metadata
		if m.BestBlockHeight != head.BestBlockHeight || !bytes.Equal(m.BestBlockHash, head.BestBlockHash) {
			continue
		}
		if m.PrunedHeight > first {
			errs = append(errs, fmt.Errorf("indexer: height %d below peer archive floor %d", first, m.PrunedHeight))
			continue
		}
		rows, err := readRange(ctx, peer, first, last)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		var work string
		if last == m.BestBlockHeight {
			if rows[len(rows)-1].Block.Hash != hex.EncodeToString(m.BestBlockHash) {
				errs = append(errs, errors.New("indexer: tip hash changed"))
				continue
			}
			work = hex.EncodeToString(m.AccumulatedDifficulty)
		} else if truncate == nil && s.Initialized && last <= s.Height && s.Height == m.BestBlockHeight && s.Hash == hex.EncodeToString(m.BestBlockHash) {
			work = hex.EncodeToString(m.AccumulatedDifficulty)
		}
		return ix.DB.Publish(ctx, s, rows, truncate, peer.GenesisHash, work)
	}
	return fmt.Errorf("indexer: cannot verify [%d,%d]: %w", first, last, errors.Join(errs...))
}

func readRange(ctx context.Context, peer *nodeclient.Candidate, first, last uint64) ([]db.IndexedBlock, error) {
	rows := make([]db.IndexedBlock, 0, last-first+1)
	for start := first; start <= last; start += BatchSize {
		verified, err := peer.GetVerifiedRange(ctx, start, min(last, start+BatchSize-1))
		if err != nil {
			return nil, err
		}
		for _, v := range verified {
			row, err := project(v)
			if err != nil {
				return nil, err
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}

func (ix *Indexer) Follow(ctx context.Context, pollInterval time.Duration) error {
	if pollInterval <= 0 {
		return errors.New("indexer: poll interval must be positive")
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		more, err := ix.Sync(ctx)
		if err != nil && ctx.Err() == nil {
			log.Printf("indexer: follow: %v (will retry)", err)
		}
		if more {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func project(v nodeclient.VerifiedBlock) (db.IndexedBlock, error) {
	header := v.Block.Header
	outputs, kernels := v.Block.Body.Outputs, v.Block.Body.Kernels
	var extras [][]byte
	for _, o := range outputs {
		if o.GetFeatures() == nil || len(o.Commitment) != 32 {
			return db.IndexedBlock{}, fmt.Errorf("indexer: incomplete output at %d", header.Height)
		}
		if o.Features.OutputType == uint32(tari_generated.OutputType_COINBASE) {
			extras = append(extras, o.Features.CoinbaseExtra)
		}
	}
	if header.Height != 0 && (len(extras) == 0 || len(kernels) == 0) {
		return db.IndexedBlock{}, fmt.Errorf("indexer: missing coinbase or kernel at %d", header.Height)
	}
	for _, k := range kernels {
		if len(k.GetExcessSig().GetSignature()) != 32 || len(k.GetExcessSig().GetPublicNonce()) != 32 {
			return db.IndexedBlock{}, fmt.Errorf("indexer: incomplete kernel at %d", header.Height)
		}
	}
	if header.Timestamp > math.MaxInt64 {
		return db.IndexedBlock{}, fmt.Errorf("indexer: invalid timestamp at %d", header.Height)
	}
	var poolTag *string
	if tag := poolattr.ResolveCoinbases(extras); tag != "" {
		poolTag = &tag
	}
	var adjusted *uint64
	if v.Difficulty != nil {
		adjusted = v.Difficulty.AdjustedDifficulty
	}
	rawAlgo := header.Pow.PowAlgo
	row := db.Block{
		Height:              header.GetHeight(),
		Hash:                fmt.Sprintf("%x", header.GetHash()),
		Version:             header.GetVersion(),
		PrevHash:            fmt.Sprintf("%x", header.GetPrevHash()),
		Timestamp:           int64(header.GetTimestamp()),
		OutputMr:            header.GetOutputMr(),
		BlockOutputMr:       header.GetBlockOutputMr(),
		KernelMr:            header.GetKernelMr(),
		InputMr:             header.GetInputMr(),
		TotalKernelOffset:   header.GetTotalKernelOffset(),
		Nonce:               header.GetNonce(),
		KernelMmrSize:       header.GetKernelMmrSize(),
		OutputMmrSize:       header.GetOutputMmrSize(),
		TotalScriptOffset:   header.GetTotalScriptOffset(),
		ValidatorNodeMr:     header.GetValidatorNodeMr(),
		ValidatorNodeSize:   header.GetValidatorNodeSize(),
		PowAlgoRaw:          rawAlgo,
		PowData:             header.GetPow().GetPowData(),
		PowAlgo:             string(poolattr.AlgoFromRaw(rawAlgo)),
		Difficulty:          v.Difficulty.GetDifficulty(),
		KernelCount:         int32(len(kernels)),
		OutputCount:         int32(len(outputs)),
		PoolTag:             poolTag,
		RewardMicroMinotari: v.Header.Reward,
		AdjustedDifficulty:  adjusted,
		AchievedDifficulty:  &v.Header.Difficulty,
	}
	return db.IndexedBlock{Block: row, Kernels: kernelRows(kernels), Outputs: outputRows(outputs)}, nil
}

// kernelRows converts a block body's raw kernels into db.Kernel rows, indexed by their
// position within the body (matching project's existing len(kernels) ->
// db.Block.KernelCount convention).
func kernelRows(kernels []*tari_generated.TransactionKernel) []db.Kernel {
	out := make([]db.Kernel, len(kernels))
	for i, k := range kernels {
		excessSig := k.GetExcessSig()
		out[i] = db.Kernel{
			Index:              int32(i),
			Features:           uint64(k.GetFeatures()),
			Fee:                k.GetFee(),
			LockHeight:         k.GetLockHeight(),
			Excess:             k.GetExcess(),
			ExcessSigNonce:     excessSig.GetPublicNonce(),
			ExcessSigSignature: excessSig.GetSignature(),
			Hash:               k.GetHash(),
		}
	}
	return out
}

// outputRows converts a block body's raw outputs into db.Output rows, indexed by their
// position within the body (matching project's existing len(outputs) ->
// db.Block.OutputCount convention).
func outputRows(outputs []*tari_generated.TransactionOutput) []db.Output {
	out := make([]db.Output, len(outputs))
	for i, o := range outputs {
		features := o.GetFeatures()
		out[i] = db.Output{
			Index:           int32(i),
			FeaturesVersion: features.GetVersion(),
			OutputType:      features.GetOutputType(),
			Maturity:        features.GetMaturity(),
			CoinbaseExtra:   features.GetCoinbaseExtra(),
			Commitment:      o.GetCommitment(),
		}
	}
	return out
}
