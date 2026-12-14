package reconcile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"strconv"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"golang.org/x/crypto/blake2b"
)

const (
	kernelTree    = "com.tari.base_layer.core.kernel_mmr.v1"
	bodyTree      = "com.tari.base_layer.core.input_mmr.v1"
	rangeProofTag = "com.tari.base_layer.common_types.bullet_rangeproofs.v1"
	payRefTag     = "com.tari.base_layer.wallet.payment_reference.v1.payment_reference"
)

// Reconstruct Tari v6.3.0 transaction hashes and per-block roots from
// the archive's full wire fields. This checks commitments to the data,
// not transaction validity, signature validity or the global UTXO tree.
//
// Tari length-prefixes each DomainSeparatedHasher update independently.
// Consensus serialization instead writes one domain followed by the fields.
func appendHashPart(dst, b []byte) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, uint64(len(b)))
	return append(dst, b...)
}

func hashPair(domain string, left, right [32]byte) [32]byte {
	var block [144]byte
	b := appendHashPart(block[:0], []byte(domain))
	b = appendHashPart(b, left[:])
	return blake2b.Sum256(appendHashPart(b, right[:]))
}

// Only occupied peaks are retained. Each one bit in the leaf count
// denotes a complete subtree. The root hashes peaks left to right.
type mmrPeaks struct {
	leaves uint64
	nodes  [64][32]byte
}

func (p *mmrPeaks) push(domain string, leaf [32]byte) {
	n := bits.TrailingZeros64(^p.leaves)
	for i := 0; i < n; i++ {
		leaf = hashPair(domain, p.nodes[i], leaf)
	}
	p.nodes[n] = leaf
	p.leaves++
}

func (p *mmrPeaks) root(domain string) [32]byte {
	var data [64*40 + 64]byte
	b := appendHashPart(data[:0], []byte(domain))
	if p.leaves == 0 {
		b = appendHashPart(b, nil)
	}
	for n := p.leaves; n != 0; {
		i := bits.Len64(n) - 1
		b = appendHashPart(b, p.nodes[i][:])
		n &^= uint64(1) << i
	}
	return blake2b.Sum256(b)
}

type bodyDomains struct {
	kernel, input, output []byte
}

func newBodyDomains(network uint32) bodyDomains {
	tag := func(name string) []byte {
		s := "com.tari.base_layer.core.transactions.v0.transaction_" + name + ".n" + strconv.FormatUint(uint64(network), 10)
		return appendHashPart(nil, []byte(s))
	}
	return bodyDomains{tag("kernel"), tag("input"), tag("output")}
}

func appendVector(dst, x []byte) []byte {
	return append(binary.LittleEndian.AppendUint32(dst, uint32(len(x))), x...)
}

// Tari scripts and execution stacks use a varint instead of the u32
// length prefix used by the other variable-length Borsh fields.
func appendScriptBytes(dst, x []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(x))), x...)
}

func addSignature(dst []byte, s *tg.ComAndPubSignature) ([]byte, error) {
	if s == nil {
		return nil, errors.New("missing commitment signature")
	}
	for _, v := range [][]byte{s.EphemeralCommitment, s.EphemeralPubkey, s.UA, s.UX, s.UY} {
		if len(v) != 32 {
			return nil, errors.New("invalid commitment signature field")
		}
		dst = appendVector(dst, v)
	}
	return dst, nil
}

func (d bodyDomains) kernelHash(k *tg.TransactionKernel) ([32]byte, error) {
	if k == nil || k.Version != 0 || k.Features > 255 || len(k.Excess) != 32 ||
		len(k.ExcessSig.GetPublicNonce()) != 32 || len(k.ExcessSig.GetSignature()) != 32 ||
		(len(k.BurnCommitment) != 0 && len(k.BurnCommitment) != 32) {
		return [32]byte{}, errors.New("invalid kernel encoding")
	}
	var buf [320]byte
	b := append(buf[:0], d.kernel...)
	b = append(b, byte(k.Version), byte(k.Features))
	b = binary.LittleEndian.AppendUint64(b, k.Fee)
	b = binary.LittleEndian.AppendUint64(b, k.LockHeight)
	b = appendVector(b, k.Excess)
	b = appendVector(b, k.ExcessSig.PublicNonce)
	b = appendVector(b, k.ExcessSig.Signature)
	if len(k.BurnCommitment) > 0 {
		b = appendVector(append(b, 1), k.BurnCommitment)
	} else {
		b = append(b, 0)
	}
	return blake2b.Sum256(b), nil
}

// A full input includes its spent output fields, with the hash of the
// proof instead of its bytes. The public networks currently use V0.
type outputData interface {
	GetFeatures() *tg.OutputFeatures
	GetCommitment() []byte
	GetScript() []byte
	GetSenderOffsetPublicKey() []byte
	GetMetadataSignature() *tg.ComAndPubSignature
	GetCovenant() []byte
	GetEncryptedData() []byte
	GetMinimumValuePromise() uint64
}

func (d bodyDomains) outputHash(o outputData, proofHash []byte) ([32]byte, error) {
	f := o.GetFeatures()
	if f == nil || f.Version > 1 || f.OutputType > uint32(tg.OutputType_BURN) || f.RangeProofType > 255 {
		return [32]byte{}, errors.New("unsupported output features")
	}
	if len(o.GetCommitment()) != 32 || len(o.GetSenderOffsetPublicKey()) != 32 || len(proofHash) != 32 {
		return [32]byte{}, errors.New("missing output hash fields")
	}
	var buf [1024]byte
	b := append(buf[:0], d.output...)
	b = append(b, 0, byte(f.Version), byte(f.OutputType))
	b = binary.LittleEndian.AppendUint64(b, f.Maturity)
	b = appendVector(b, f.CoinbaseExtra)
	if side := f.SidechainFeature; side == nil {
		b = append(b, 0)
	} else {
		key := side.GetConfidentialOutput().GetClaimPublicKey()
		if len(key) != 32 || f.OutputType != uint32(tg.OutputType_BURN) {
			return [32]byte{}, errors.New("unsupported sidechain feature")
		}
		// Borsh Option::Some followed by SideChainFeatureData::ConfidentialOutput.
		b = appendVector(append(b, 1, 2), key)
		if id := side.SidechainId; id == nil {
			b = append(b, 0)
		} else {
			if len(id.PublicKey) != 32 || len(id.KnowledgeProof.GetPublicNonce()) != 32 || len(id.KnowledgeProof.GetSignature()) != 32 {
				return [32]byte{}, errors.New("incomplete sidechain identifier")
			}
			b = appendVector(append(b, 1), id.PublicKey)
			b = appendVector(b, id.KnowledgeProof.PublicNonce)
			b = appendVector(b, id.KnowledgeProof.Signature)
		}
	}
	b = append(b, byte(f.RangeProofType))
	b = appendVector(b, o.GetCommitment())
	b = append(b, proofHash...)
	b = appendScriptBytes(b, o.GetScript())
	b = appendVector(b, o.GetSenderOffsetPublicKey())
	b, err := addSignature(b, o.GetMetadataSignature())
	if err != nil {
		return [32]byte{}, err
	}
	b = append(b, o.GetCovenant()...) // The RPC already supplies the Borsh covenant.
	b = appendVector(b, o.GetEncryptedData())
	b = binary.LittleEndian.AppendUint64(b, o.GetMinimumValuePromise())
	return blake2b.Sum256(b), nil
}

func (d bodyDomains) inputHash(in *tg.TransactionInput) ([32]byte, error) {
	if in == nil || in.Version != 0 || len(in.OutputHash) != 0 {
		return [32]byte{}, errors.New("missing full V0 spent output")
	}
	spent, err := d.outputHash(in, in.RangeproofHash)
	if err != nil {
		return [32]byte{}, err
	}
	var buf [1024]byte
	b := append(buf[:0], d.input...)
	b, err = addSignature(append(b, byte(in.Version)), in.ScriptSignature)
	if err != nil {
		return [32]byte{}, err
	}
	b = appendScriptBytes(b, in.InputData)
	return blake2b.Sum256(append(b, spent[:]...)), nil
}

func (d bodyDomains) newOutputHash(o *tg.TransactionOutput) ([32]byte, error) {
	if o == nil || o.Version != 0 {
		return [32]byte{}, errors.New("missing V0 output")
	}
	var digest [32]byte
	if o.RangeProof != nil {
		var data [1024]byte
		b := appendHashPart(data[:0], []byte(rangeProofTag))
		digest = blake2b.Sum256(appendHashPart(b, o.RangeProof.ProofBytes))
	}
	return d.outputHash(o, digest[:])
}

// Only the kernel tree is cumulative. The output tree consumes coinbase
// leaves followed by one root for all other outputs, even if empty.
func (d bodyDomains) checkBody(b *tg.Block, kernels *mmrPeaks) error {
	h, body := b.Header, b.Body
	for i, k := range body.Kernels {
		leaf, err := d.kernelHash(k)
		if err != nil {
			return fmt.Errorf("kernel %d: %w", i, err)
		}
		if !bytes.Equal(leaf[:], k.Hash) {
			return fmt.Errorf("kernel hash mismatch at index %d", i)
		}
		if kernels != nil {
			kernels.push(kernelTree, leaf)
		}
	}
	if kernels != nil {
		root := kernels.root(kernelTree)
		if h.KernelMmrSize != kernels.leaves || !bytes.Equal(root[:], h.KernelMr) {
			return errors.New("cumulative kernel root mismatch")
		}
	}
	var inputs, normal, outputs mmrPeaks
	for i, in := range body.Inputs {
		leaf, err := d.inputHash(in)
		if err != nil {
			return fmt.Errorf("input %d: %w", i, err)
		}
		if !bytes.Equal(leaf[:], in.Hash) {
			return fmt.Errorf("input hash mismatch at index %d", i)
		}
		inputs.push(bodyTree, leaf)
	}
	root := inputs.root(bodyTree)
	if !bytes.Equal(root[:], h.InputMr) {
		return errors.New("input root mismatch")
	}
	for i, o := range body.Outputs {
		leaf, err := d.newOutputHash(o)
		if err != nil {
			return fmt.Errorf("output %d: %w", i, err)
		}
		if !bytes.Equal(leaf[:], o.Hash) {
			return fmt.Errorf("output hash mismatch at index %d", i)
		}
		if len(o.PaymentReference) != 0 {
			if len(h.Hash) != 32 || len(o.PaymentReference) != 32 ||
				hashPair(payRefTag, [32]byte(h.Hash), leaf) != [32]byte(o.PaymentReference) {
				return fmt.Errorf("payment reference mismatch at index %d", i)
			}
		}
		if o.Features.OutputType == uint32(tg.OutputType_COINBASE) {
			outputs.push(bodyTree, leaf)
		} else {
			normal.push(bodyTree, leaf)
		}
	}
	outputs.push(bodyTree, normal.root(bodyTree))
	root = outputs.root(bodyTree)
	if !bytes.Equal(root[:], h.BlockOutputMr) {
		return errors.New("block output root mismatch")
	}
	return nil
}

// Increment counters only after all the available roots for a block agree.
// A suffix cannot reconstruct the earlier kernel peaks.
type bodyProofs struct {
	KernelHashes      uint64 `json:"kernel_hashes"`
	InputHashes       uint64 `json:"input_hashes"`
	OutputHashes      uint64 `json:"output_hashes"`
	PaymentReferences uint64 `json:"payment_references"`
	KernelRoots       uint64 `json:"cumulative_kernel_roots"`
	BodyRoots         uint64 `json:"input_and_block_output_root_pairs"`
}

func (p *bodyProofs) verify(d bodyDomains, block *tg.Block, kernels *mmrPeaks) error {
	if err := d.checkBody(block, kernels); err != nil {
		return err
	}
	p.BodyRoots++
	if kernels != nil {
		p.KernelRoots++
	}
	p.KernelHashes += uint64(len(block.Body.Kernels))
	p.InputHashes += uint64(len(block.Body.Inputs))
	p.OutputHashes += uint64(len(block.Body.Outputs))
	for _, o := range block.Body.Outputs {
		if len(o.PaymentReference) > 0 {
			p.PaymentReferences++
		}
	}
	return nil
}
