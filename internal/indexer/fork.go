package indexer

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

// Candidates has checked network, genesis, height and work for equal tip
// hashes. Retry a failed stream in full. A successful conflicting observation
// must reach the caller, even if a different peer would tell us what we expect.
func sameHeadHeaders(ctx context.Context, peers []*nodeclient.Candidate, from, to uint64) ([]*tg.BlockHeaderResponse, error) {
	head := peers[0].Tip.Metadata.BestBlockHash
	var errs []error
	for _, peer := range peers {
		if !bytes.Equal(peer.Tip.Metadata.BestBlockHash, head) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		headers, err := peer.ListHeaders(ctx, from, to)
		if err == nil {
			return headers, nil
		}
		errs = append(errs, err)
	}
	return nil, fmt.Errorf("indexer: selected head headers [%d,%d]: %w", from, to, errors.Join(errs...))
}

// Walk back from the observed fork, bounded by coverage and rollback depth.
// A one-block reorg already supplied the parent's hash. For deeper forks
// check each complete ascending window against the child on its right.
func (ix *Indexer) forkStart(ctx context.Context, s db.ChainState, peers []*nodeclient.Candidate, overlap *tg.BlockHeader) (uint64, error) {
	floor := max(s.Start, s.Height-min(s.Height, ix.MaxReorgDepth))
	end, expected := overlap.Height, overlap.PrevHash
	for end > floor {
		n := min(uint64(BatchSize), end-floor)
		lo := end - n
		local, err := ix.DB.ListBlocks(ctx, int64(end), int(n))
		if err != nil {
			return 0, err
		}
		if len(local) != int(n) || local[len(local)-1].Height != lo {
			return 0, fmt.Errorf("indexer: incomplete local ancestor range [%d,%d]", lo, end-1)
		}
		if local[0].Hash == hex.EncodeToString(expected) {
			return end, nil
		}
		if n == 1 {
			break
		}
		headers, err := sameHeadHeaders(ctx, peers, lo, end-1)
		if err != nil {
			return 0, err
		}
		if !bytes.Equal(headers[len(headers)-1].Header.Hash, expected) {
			return 0, fmt.Errorf("indexer: branch changed during ancestor search at %d", end-1)
		}
		for i := 1; i < len(local); i++ {
			if local[i].Hash == hex.EncodeToString(headers[len(headers)-1-i].Header.Hash) {
				return local[i].Height + 1, nil
			}
		}
		end, expected = lo, headers[0].Header.PrevHash
	}
	return 0, fmt.Errorf("indexer: no common ancestor inside coverage and reorg limit %d", ix.MaxReorgDepth)
}

// A connected page can still belong to a different fork than the one that
// authorized deletion. Check the overlap before any write. If this page
// doesn't reach the selected tip, recheck the source of its work as well.
func checkReplacement(ctx context.Context, peer *nodeclient.Candidate, rows []db.IndexedBlock, observed *tg.BlockHeader) error {
	if len(rows) == 0 || observed.Height < rows[0].Block.Height || observed.Height-rows[0].Block.Height >= uint64(len(rows)) {
		return errors.New("indexer: replacement omits observed fork")
	}
	row := rows[observed.Height-rows[0].Block.Height].Block
	if row.Hash != hex.EncodeToString(observed.Hash) || row.PrevHash != hex.EncodeToString(observed.PrevHash) {
		return fmt.Errorf("indexer: replacement branch changed at %d", observed.Height)
	}
	head := peer.Tip.Metadata
	if rows[len(rows)-1].Block.Height < head.BestBlockHeight {
		headers, err := peer.ListHeaders(ctx, head.BestBlockHeight, head.BestBlockHeight)
		if err != nil {
			return err
		}
		if !bytes.Equal(headers[0].Header.Hash, head.BestBlockHash) {
			return errors.New("indexer: replacement head changed during fetch")
		}
	}
	return nil
}
