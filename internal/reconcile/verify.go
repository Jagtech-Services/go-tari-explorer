package reconcile

import (
	"bytes"
	"context"
	"crypto/sha3"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolattr"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"golang.org/x/crypto/blake2b"
)

// Pinned by the network-specific genesis sanity tests in Tari v6.3.0,
// base_layer/core/src/blocks/genesis_block.rs. LocalNet can be a fixture.
const (
	mainnetGenesis   = "01f0cf665bd4cd31cbb2b2470236389c483522b350335e10a4a5dca34cb85990"
	esmeraldaGenesis = "3c3681ad318eb54ca3f3e8aed79d3d207d94a5291aec84ba1a0b628633db3621"
)

// Tari v6.3.0 genesis_block.rs pins the public networks' premine bodies.
// The output SMT size is net of spends, not the number of output records.
type genesisSpec struct {
	hash                     string
	timestamp                uint64
	inputs, outputs, kernels int
}

func publicGenesis(network uint32) (genesisSpec, bool) {
	switch network {
	case 0:
		return genesisSpec{mainnetGenesis, 1746511200, 253, 674, 254}, true
	case 38:
		return genesisSpec{esmeraldaGenesis, 1746770400, 313, 794, 314}, true
	default:
		return genesisSpec{}, false
	}
}

// A frozen checkpoint may be arbitrarily old. Tari's future time limit
// applies relative to the observation, not today's reconciliation date.
func checkTimestamp(network uint32, h *tg.BlockHeader, verifiedAt *time.Time) error {
	at := time.Now()
	if verifiedAt != nil {
		at = *verifiedAt
	}
	const futureTimeLimit = 540 * time.Second
	if h.Timestamp > uint64(at.Add(futureTimeLimit).Unix()) {
		return errors.New("header exceeds checkpoint future time limit")
	}
	if g, ok := publicGenesis(network); ok {
		if h.Height == 0 && h.Timestamp != g.timestamp || h.Height > 0 && h.Timestamp <= g.timestamp {
			return errors.New("header timestamp inconsistent with genesis")
		}
	}
	return nil
}

// Kernel MMR size is cumulative leaf count. Check it against the actual
// body even when ListHeaders.num_transactions and GetBlocks agree.
func checkBodyCounts(network uint32, block *tg.Block, previousKernels uint64) error {
	h, body := block.Header, block.Body
	if h.Height == 0 {
		if g, ok := publicGenesis(network); ok && (len(body.Inputs) != g.inputs || len(body.Outputs) != g.outputs || len(body.Kernels) != g.kernels) {
			return errors.New("incomplete or unexpected genesis body")
		}
	}
	if h.KernelMmrSize < previousKernels || h.KernelMmrSize-previousKernels != uint64(len(body.Kernels)) {
		return errors.New("kernel count disagrees with cumulative MMR size")
	}
	return nil
}

// emission follows the integer recurrence in Tari v6.3.0 consensus/emission.rs.
// Never initialize from a value being checked or restart at a batch boundary.
type emission struct {
	height, initial, reward, supply           uint64
	inflationDivisor, epochLength, untilReset uint64
}

func newEmission(network uint32) emission {
	if network == 16 {
		return emission{initial: 18_462_816_327, inflationDivisor: 10, epochLength: 100}
	}
	return emission{initial: 13_952_877_857, supply: 6_300_000_000_000_000, inflationDivisor: 100, epochLength: 30 * 24 * 366}
}

func (e *emission) at(ctx context.Context, h uint64) (uint64, error) {
	if h < e.height {
		return 0, errors.New("emission heights out of sequence")
	}
	for e.height < h {
		if e.height%4096 == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		e.height++
		if e.height == 1 {
			e.reward = e.initial
		} else if e.untilReset > 1 {
			e.untilReset--
		} else {
			// The configured rates divide 10,000 exactly. Divide before any
			// multiplication to avoid overflowing a 64-bit intermediate.
			floor := e.supply / e.inflationDivisor / e.epochLength / 1_000_000 * 1_000_000
			r := e.reward
			decay := r - (r >> 21) - (r >> 22) - (r >> 23) - (r >> 25) - (r >> 26) - (r >> 37)
			if e.untilReset == 1 || decay <= floor {
				e.reward = floor
				e.untilReset = e.epochLength
			} else {
				e.reward = decay
			}
		}
		if math.MaxUint64-e.supply < e.reward {
			return 0, errors.New("emission supply overflow")
		}
		e.supply += e.reward
	}
	return e.reward, nil
}

// Tari v6.3.0 consensus_constants.rs schedules. Esmeralda added RXT at
// 52,000 without a version bump. Its chain goes directly from V0 to V2.
func headerVersion(network uint32, height uint64) uint32 {
	switch {
	case network == 38 && height >= 82_000 || network == 0 && height >= 95_000:
		return 2
	case network == 0 && height >= 15_000:
		return 1
	default:
		return 0
	}
}

// headerHashes reconstructs both Borsh preimages from wire fields. Each
// domain-separated hash includes the network byte in its ASCII label.
func headerHashes(network uint32, h *tg.BlockHeader) (mining, block [32]byte, err error) {
	if h == nil || h.Version != headerVersion(network, h.Height) || h.Pow == nil || !activeAlgorithm(network, h.Height, h.Pow.PowAlgo) || h.Timestamp > math.MaxInt64 {
		return mining, block, errors.New("invalid header metadata")
	}
	for _, v := range [][]byte{h.PrevHash, h.InputMr, h.OutputMr, h.BlockOutputMr, h.KernelMr, h.TotalKernelOffset, h.TotalScriptOffset, h.ValidatorNodeMr} {
		if len(v) != 32 {
			return mining, block, errors.New("invalid header field width")
		}
	}
	le := binary.LittleEndian
	domain := fmt.Sprintf("com.tari.base_layer.core.blocks.v0.block_header.n%d", network)
	prefix := append(le.AppendUint64(nil, uint64(len(domain))), domain...)
	b := le.AppendUint16(prefix, uint16(h.Version))
	b = le.AppendUint64(b, h.Height)
	b = append(b, h.PrevHash...)
	b = le.AppendUint64(b, h.Timestamp)
	b = append(b, h.InputMr...)
	b = append(b, h.OutputMr...)
	b = le.AppendUint64(b, h.OutputMmrSize)
	b = append(b, h.BlockOutputMr...)
	b = append(b, h.KernelMr...)
	b = le.AppendUint64(b, h.KernelMmrSize)
	b = append(le.AppendUint32(b, 32), h.TotalKernelOffset...)
	b = append(le.AppendUint32(b, 32), h.TotalScriptOffset...)
	b = append(b, h.ValidatorNodeMr...)
	mining = blake2b.Sum256(le.AppendUint64(b, h.ValidatorNodeSize))
	b = append(prefix, mining[:]...)
	b = append(b, byte(h.Pow.PowAlgo))
	b = append(le.AppendUint32(b, uint32(len(h.Pow.PowData))), h.Pow.PowData...)
	block = blake2b.Sum256(le.AppendUint64(b, h.Nonce))
	return mining, block, nil
}

// Validate SHA3X and C29 against the mining preimage. RandomX proof
// validation is outside this command.
func checkScore(network uint32, h *tg.BlockHeader, mining [32]byte, achieved uint64) error {
	if h.Height == 0 {
		if achieved != 1 || !bytes.Equal(h.PrevHash, make([]byte, 32)) {
			return errors.New("invalid genesis metadata")
		}
		return nil
	}
	var digest [32]byte
	switch h.Pow.PowAlgo {
	case 1:
		b := binary.LittleEndian.AppendUint64(nil, h.Nonce)
		b = append(b, mining[:]...)
		b = append(b, 1)
		digest = sha3.Sum256(append(b, h.Pow.PowData...))
		digest = sha3.Sum256(digest[:])
		digest = sha3.Sum256(digest[:])
	case 3:
		if err := checkC29(mining, h.Nonce, h.Pow.PowData, c29Bipartite(network, h.Height)); err != nil {
			return err
		}
		digest = blake2b.Sum256(h.Pow.PowData)
	default:
		return nil
	}
	d := new(big.Int).SetBytes(digest[:])
	if d.Sign() == 0 {
		return errors.New("zero proof digest")
	}
	limit := new(big.Int).Lsh(big.NewInt(1), 256)
	limit.Sub(limit, big.NewInt(1)).Div(limit, d)
	score := uint64(math.MaxUint64)
	if limit.IsUint64() {
		score = limit.Uint64()
	}
	if score != achieved {
		return errors.New("independent proof score mismatch")
	}
	return nil
}

// reference converts only fields represented in the index. This path does
// not call the indexer's projection or load any measurement from Postgres.
func reference(network uint32, v nodeclient.VerifiedBlock, subsidy, previousKernels uint64, verifiedAt *time.Time) (*db.IndexedBlock, error) {
	h, body := v.Block.Header, v.Block.Body
	mining, hash, err := headerHashes(network, h)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(hash[:], h.Hash) {
		return nil, errors.New("independent block hash mismatch")
	}
	if err := checkTimestamp(network, h, verifiedAt); err != nil {
		return nil, err
	}
	if err := checkBodyCounts(network, v.Block, previousKernels); err != nil {
		return nil, err
	}
	if err := checkScore(network, h, mining, v.Header.Difficulty); err != nil {
		return nil, err
	}
	if h.Height != 0 && (v.Difficulty.GetAdjustedDifficulty() == 0 || len(body.Kernels) == 0) {
		return nil, errors.New("missing adjusted target or kernel set")
	}
	row := &db.IndexedBlock{}
	reward := subsidy
	for i, k := range body.Kernels {
		if len(k.GetExcess()) != 32 || len(k.GetHash()) != 32 || len(k.GetExcessSig().GetPublicNonce()) != 32 || len(k.GetExcessSig().GetSignature()) != 32 {
			return nil, errors.New("incomplete archive kernel")
		}
		if k.Fee > math.MaxUint64-reward {
			return nil, errors.New("reward overflow")
		}
		reward += k.Fee
		row.Kernels = append(row.Kernels, db.Kernel{
			BlockHeight: h.Height, Index: int32(i), Features: uint64(k.Features), Fee: k.Fee, LockHeight: k.LockHeight,
			Excess: k.Excess, ExcessSigNonce: k.ExcessSig.PublicNonce, ExcessSigSignature: k.ExcessSig.Signature, Hash: k.Hash,
		})
	}
	if reward != v.Header.Reward {
		return nil, errors.New("header reward differs from emission plus fees")
	}
	var extras [][]byte
	for i, o := range body.Outputs {
		if o.GetFeatures() == nil || len(o.GetCommitment()) != 32 {
			return nil, errors.New("incomplete archive output")
		}
		f := o.Features
		if f.OutputType == uint32(tg.OutputType_COINBASE) {
			extras = append(extras, f.CoinbaseExtra)
		}
		row.Outputs = append(row.Outputs, db.Output{
			BlockHeight: h.Height, Index: int32(i), FeaturesVersion: f.Version, OutputType: f.OutputType, Maturity: f.Maturity,
			CoinbaseExtra: nonNil(f.CoinbaseExtra), Commitment: o.Commitment,
		})
	}
	if h.Height != 0 && len(extras) == 0 {
		return nil, errors.New("missing coinbase")
	}
	row.Block = db.Block{
		Height: h.Height, Hash: hex.EncodeToString(h.Hash), Version: h.Version, PrevHash: hex.EncodeToString(h.PrevHash), Timestamp: int64(h.Timestamp),
		OutputMr: h.OutputMr, BlockOutputMr: h.BlockOutputMr, KernelMr: h.KernelMr, InputMr: h.InputMr,
		TotalKernelOffset: h.TotalKernelOffset, Nonce: h.Nonce, KernelMmrSize: h.KernelMmrSize, OutputMmrSize: h.OutputMmrSize,
		TotalScriptOffset: h.TotalScriptOffset, ValidatorNodeMr: h.ValidatorNodeMr, ValidatorNodeSize: h.ValidatorNodeSize,
		PowAlgoRaw: h.Pow.PowAlgo, PowData: nonNil(h.Pow.PowData), PowAlgo: [...]string{"RXM", "SHA3X", "RXT", "C29"}[h.Pow.PowAlgo],
		KernelCount: int32(len(body.Kernels)), OutputCount: int32(len(body.Outputs)),
		RewardMicroMinotari: reward, AchievedDifficulty: &v.Header.Difficulty,
	}
	if v.Difficulty != nil {
		row.Block.Difficulty = v.Difficulty.Difficulty
		row.Block.AdjustedDifficulty = v.Difficulty.AdjustedDifficulty
	}
	if label := poolattr.ResolveCoinbases(extras); label != "" {
		row.Block.PoolTag = &label
	}
	// The archive-side projection uses the wire output hash checked
	// independently against the header roots before comparison. Derive
	// references from this header even if the optional RPC field is absent.
	_, hasPayments := publicGenesis(network)
	for _, o := range body.Outputs {
		if len(o.PaymentReference) > 0 || len(o.Hash) > 0 {
			hasPayments = true
			break
		}
	}
	if hasPayments {
		payment := new(db.PaymentIndex)
		for i, o := range body.Outputs {
			if len(o.Hash) != 32 {
				return nil, fmt.Errorf("missing output hash at index %d", i)
			}
			ref := hashPair(payRefTag, hash, [32]byte(o.Hash))
			payment.Created = append(payment.Created, db.Receipt{OutputHash: o.Hash, Reference: ref[:], Minimum: o.MinimumValuePromise})
		}
		d := txhash.New(network)
		for i, in := range body.Inputs {
			spent, err := d.SpentOutput(in)
			if err != nil {
				return nil, fmt.Errorf("spent output %d: %w", i, err)
			}
			payment.Spent = append(payment.Spent, spent[:])
		}
		row.Payments = payment
	}
	return row, nil
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}
