package reconcile

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"math/big"
	"slices"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

type peerRecord struct {
	Version string `json:"version"`
	Tip     uint64 `json:"tip_height"`
	Hash    string `json:"tip_hash"`
	Work    string `json:"accumulated_work"`
	Floor   uint64 `json:"pruned_height"`
	Synced  bool   `json:"initial_sync_achieved"`
	State   string `json:"state"`
}

func peerInfo(peer *nodeclient.Candidate) peerRecord {
	t := peer.Tip
	m := t.Metadata
	return peerRecord{Version: peer.Version, Tip: m.BestBlockHeight, Hash: hex.EncodeToString(m.BestBlockHash),
		Work: hex.EncodeToString(m.AccumulatedDifficulty), Floor: m.PrunedHeight, Synced: t.InitialSyncAchieved, State: t.BaseNodeState.String()}
}

type totals struct {
	Blocks        uint64            `json:"blocks"`
	Kernels       uint64            `json:"kernels"`
	Outputs       uint64            `json:"outputs"`
	PaymentBlocks uint64            `json:"payment_blocks"`
	Receipts      uint64            `json:"payment_references"`
	SpentOutputs  uint64            `json:"spent_outputs"`
	Fees          string            `json:"fees_micro_minotari"`
	Rewards       string            `json:"rewards_micro_minotari"`
	Attributed    uint64            `json:"pool_attributed_blocks"`
	Adjusted      uint64            `json:"adjusted_targets"`
	ByAlgorithm   map[string]uint64 `json:"blocks_by_algorithm"`
	Digest        string            `json:"sha256"`
}

type accumulator struct {
	totals
	fees, rewards big.Int
	hash          hash.Hash
}

func newAccumulator() *accumulator {
	return &accumulator{totals: totals{ByAlgorithm: map[string]uint64{}}, hash: sha256.New()}
}

func (a *accumulator) summary() totals {
	t := a.totals
	t.Fees = a.fees.String()
	t.Rewards = a.rewards.String()
	t.Digest = hex.EncodeToString(a.hash.Sum(nil))
	return t
}

func (a *accumulator) add(b *db.IndexedBlock) ([]byte, error) {
	// Canonical projection is exactly one compact JSON object per height,
	// ascending, followed by LF. Encode nil bytes as empty on both paths.
	if b != nil {
		b.Block.PowData = nonNil(b.Block.PowData)
		for i := range b.Outputs {
			b.Outputs[i].CoinbaseExtra = nonNil(b.Outputs[i].CoinbaseExtra)
		}
		a.Blocks++
		a.Kernels += uint64(len(b.Kernels))
		a.Outputs += uint64(len(b.Outputs))
		if b.Payments != nil {
			a.PaymentBlocks++
			a.Receipts += uint64(len(b.Payments.Created))
			a.SpentOutputs += uint64(len(b.Payments.Spent))
		}
		a.ByAlgorithm[b.Block.PowAlgo]++
		if b.Block.PoolTag != nil {
			a.Attributed++
		}
		if b.Block.AdjustedDifficulty != nil {
			a.Adjusted++
		}
		a.rewards.Add(&a.rewards, new(big.Int).SetUint64(b.Block.RewardMicroMinotari))
		for i := range b.Kernels {
			a.fees.Add(&a.fees, new(big.Int).SetUint64(b.Kernels[i].Fee))
		}
	}
	raw, err := json.Marshal(b)
	if err != nil {
		return nil, err
	}
	a.hash.Write(raw)
	a.hash.Write([]byte{'\n'})
	return raw, nil
}

type manifest struct {
	witness         *headerWitness
	out             *json.Encoder
	index, archive  *accumulator
	differences     uint64
	interval        time.Duration
	retries, splits uint64
	incomplete      bool
	sha3x, c29      uint64
	rawMode         string
	rawTargets      uint64
	verifiedWork    string
	proofs          bodyProofs
}

func newManifest(w io.Writer) *manifest {
	return &manifest{out: json.NewEncoder(w), index: newAccumulator(), archive: newAccumulator(), rawMode: "not_started"}
}

func (m *manifest) compare(height uint64, index, archive *db.IndexedBlock) error {
	a, err := m.index.add(index)
	if err != nil {
		return err
	}
	b, err := m.archive.add(archive)
	if err != nil {
		return err
	}
	if height > 0 {
		switch archive.Block.PowAlgo {
		case "SHA3X":
			m.sha3x++
		case "C29":
			m.c29++
		}
	}
	if bytes.Equal(a, b) {
		return nil
	}
	if index == nil || len(index.Kernels) < len(archive.Kernels) || len(index.Outputs) < len(archive.Outputs) ||
		(archive.Payments != nil && index.Payments == nil) ||
		index.Block.AchievedDifficulty == nil || height > 0 && (index.Block.AdjustedDifficulty == nil || index.Block.Difficulty == 0 || index.Block.RewardMicroMinotari == 0) {
		m.incomplete = true
	}
	// Decode only mismatches. UseNumber preserves distinct adjacent uint64s.
	var fields []string
	if index == nil {
		fields = []string{"missing_block"}
	} else {
		var values [2]any
		for i, raw := range [][]byte{a, b} {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&values[i]); err != nil {
				return err
			}
		}
		fields = changedFields(nil, "", values[0], values[1])
		slices.Sort(fields)
	}
	m.differences++
	return m.out.Encode(map[string]any{
		"type": "difference", "height": height, "fields": fields,
		"index_sha256": fmt.Sprintf("%x", sha256.Sum256(a)), "archive_sha256": fmt.Sprintf("%x", sha256.Sum256(b)),
	})
}

func changedFields(fields []string, path string, a, b any) []string {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok {
			return append(fields, path)
		}
		for k, v := range x {
			p := k
			if path != "" {
				p = path + "." + k
			}
			if other, exists := y[k]; exists {
				fields = changedFields(fields, p, v, other)
			} else {
				fields = append(fields, p)
			}
		}
		for k := range y {
			if _, ok := x[k]; !ok {
				if path != "" {
					k = path + "." + k
				}
				fields = append(fields, k)
			}
		}
	case []any:
		y, ok := b.([]any)
		if !ok {
			return append(fields, path)
		}
		if len(x) != len(y) {
			fields = append(fields, path+".length")
		}
		for i := range min(len(x), len(y)) {
			fields = changedFields(fields, fmt.Sprintf("%s[%d]", path, i), x[i], y[i])
		}
	default:
		if a != b {
			fields = append(fields, path)
		}
	}
	return fields
}

func (m *manifest) finish(err error, qualified bool) error {
	matched := err == nil && m.differences == 0
	summary := map[string]any{
		"type": "summary", "finished_at": time.Now().UTC(), "complete": err == nil && !m.incomplete, "matched": matched,
		"qualified": matched && qualified, "different_heights": m.differences,
		"batch_interval": m.interval.String(), "retries": m.retries, "archive_splits": m.splits,
		"archive": m.archive.summary(), "index": m.index.summary(),
		"raw_target_verification": m.rawMode,
		"body_checks":             m.proofs,
		"recomputed": map[string]uint64{
			"header_hashes": m.archive.Blocks, "emission_plus_fees": m.archive.Blocks, "kernel_mmr_deltas": m.archive.Blocks,
			"raw_lwma_targets": m.rawTargets, "adjusted_from_base": m.archive.Adjusted, "sha3x_scores": m.sha3x, "c29_digest_scores": m.c29, "c29_cycles": m.c29,
		},
	}
	if m.verifiedWork != "" {
		summary["verified_checkpoint_work"] = m.verifiedWork
	}
	if err != nil {
		summary["error"] = err.Error()
	}
	if m.witness != nil {
		summary["header_witness"] = m.witness.summary()
	}
	return m.out.Encode(summary)
}
