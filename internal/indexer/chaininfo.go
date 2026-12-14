package indexer

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

// Pinned by Tari v6.3.0 base_layer/core/src/blocks/genesis_block.rs.
// Keep these publication guards independent of the reconciliation command.
type genesisSpec struct {
	network                  uint32
	hash                     string
	inputs, outputs, kernels int
}

var publicChains = [...]genesisSpec{
	{0, "01f0cf665bd4cd31cbb2b2470236389c483522b350335e10a4a5dca34cb85990", 253, 674, 254},
	{38, "3c3681ad318eb54ca3f3e8aed79d3d207d94a5291aec84ba1a0b628633db3621", 313, 794, 314},
}

// ResolveGenesis chooses the writer's identity before opening a new index.
// With only a public network byte, pin the official genesis. An explicit
// trusted hash can identify a private fork using the same byte, but a known
// public genesis is never accepted under a different network. LocalNet and
// custom networks without a hash use the database or first eligible peer.
func ResolveGenesis(network *uint32, explicit string) (string, error) {
	if explicit != "" {
		if raw, err := hex.DecodeString(explicit); err != nil || len(raw) != 32 {
			return "", errors.New("indexer: invalid trusted genesis hash")
		}
		hash := strings.ToLower(explicit)
		if spec := publicGenesis(hash); spec != nil && network != nil && spec.network != *network {
			return "", errors.New("indexer: public genesis conflicts with configured network")
		}
		return hash, nil
	}
	if network != nil {
		for _, chain := range publicChains {
			if chain.network == *network {
				return chain.hash, nil
			}
		}
	}
	return "", nil
}

func publicGenesis(hash string) *genesisSpec {
	for i := range publicChains {
		if publicChains[i].hash == hash {
			return &publicChains[i]
		}
	}
	return nil
}

func checkGenesis(block *tari.Block, hash string, spec *genesisSpec) error {
	h, b := block.Header, block.Body
	if hex.EncodeToString(h.Hash) != hash {
		return errors.New("indexer: genesis changed during fetch")
	}
	if spec == nil {
		return nil
	}
	// The output SMT only includes unspent outputs. The premine creates
	// and spends some outputs within the genesis block.
	if !bytes.Equal(h.PrevHash, make([]byte, 32)) || len(b.Inputs) != spec.inputs || len(b.Outputs) != spec.outputs || len(b.Kernels) != spec.kernels ||
		h.OutputMmrSize != uint64(spec.outputs-spec.inputs) || h.KernelMmrSize != uint64(spec.kernels) {
		return errors.New("indexer: incomplete or inconsistent public genesis")
	}
	return nil
}

// The caller's revision is checked again by DB.Publish. Only the common
// ancestor survives a reorg, so ignore any successor in the old suffix.
type neighbors struct {
	parent, successor *db.Block
}

func (ix *Indexer) boundaries(ctx context.Context, state db.ChainState, first, last uint64, replacing bool) (neighbors, error) {
	var n neighbors
	if state.Initialized && first > state.Start {
		parent, err := ix.DB.GetBlock(ctx, first-1)
		if err != nil {
			return n, err
		}
		n.parent = &parent
	}
	if state.Initialized && !replacing && last < state.Height {
		next, err := ix.DB.GetBlock(ctx, last+1)
		if err != nil {
			return n, err
		}
		n.successor = &next
	}
	return n, nil
}

func (n neighbors) predecessor(ctx context.Context, p *nodeclient.Candidate, first uint64, spec *genesisSpec) (db.Block, error) {
	if n.parent != nil {
		if spec != nil && n.parent.Height == 0 && (n.parent.Hash != spec.hash ||
			n.parent.KernelMmrSize != uint64(spec.kernels) || n.parent.OutputMmrSize != uint64(spec.outputs-spec.inputs) ||
			n.parent.KernelCount != int32(spec.kernels) || n.parent.OutputCount != int32(spec.outputs)) {
			return db.Block{}, errors.New("indexer: inconsistent stored public genesis")
		}
		return *n.parent, nil
	}
	if first == 0 {
		return db.Block{}, nil
	}
	if first == 1 {
		parent := db.Block{Hash: p.GenesisHash}
		if spec != nil {
			parent.KernelMmrSize = uint64(spec.kernels)
			parent.OutputMmrSize = uint64(spec.outputs - spec.inputs)
		}
		return parent, nil
	}
	// Sparse bootstrap, a prepend, or a replay at the coverage floor. The
	// preceding header is available even on a peer that pruned its body.
	headers, err := p.ListHeaders(ctx, first-1, first-1)
	if err != nil {
		return db.Block{}, fmt.Errorf("indexer: fetch predecessor at %d: %w", first-1, err)
	}
	h := headers[0].Header
	return db.Block{Height: h.Height, Hash: hex.EncodeToString(h.Hash), KernelMmrSize: h.KernelMmrSize, OutputMmrSize: h.OutputMmrSize}, nil
}

func checkParent(prev, b db.Block, spec *genesisSpec) error {
	if b.Height == 0 {
		return nil
	}
	if prev.Height+1 != b.Height || prev.Hash != b.PrevHash {
		return fmt.Errorf("indexer: parent mismatch at %d", b.Height)
	}
	if spec == nil {
		return nil
	}
	// Every public block after genesis adds at least one kernel. Checking
	// the cumulative delta against the body catches a peer omitting the
	// same kernels from GetBlocks and ListHeaders.num_transactions.
	if prev.KernelMmrSize < uint64(spec.kernels)+prev.Height || b.KernelMmrSize <= prev.KernelMmrSize ||
		b.KernelMmrSize-prev.KernelMmrSize != uint64(b.KernelCount) {
		return fmt.Errorf("indexer: inconsistent kernel MMR size at %d", b.Height)
	}
	// Tari v6.3.0 calculate_mmr_roots adds at most one live SMT leaf
	// per output. Burns and spends can reduce the net change, including
	// below zero. A larger increase proves the body cannot be complete.
	if b.OutputCount < 0 || b.OutputMmrSize > prev.OutputMmrSize && b.OutputMmrSize-prev.OutputMmrSize > uint64(b.OutputCount) {
		return fmt.Errorf("indexer: inconsistent output SMT size at %d", b.Height)
	}
	return nil
}
