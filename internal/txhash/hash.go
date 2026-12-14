// Package txhash implements Tari v6.3.0 transaction preimages and
// payment references. Computing a hash does not validate signatures,
// range proofs or consensus rules.
package txhash

import (
	"encoding/binary"
	"errors"
	"strconv"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"golang.org/x/crypto/blake2b"
)

const rangeProofTag = "com.tari.base_layer.common_types.bullet_rangeproofs.v1"

func appendHashPart(dst, b []byte) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, uint64(len(b)))
	return append(dst, b...)
}

// PaymentReference commits to the creating block and output. Domain-separated
// hashing length-prefixes each update, unlike consensus encoding which
// length-prefixes the domain and then writes the Borsh fields.
func PaymentReference(block, output [32]byte) [32]byte {
	const label = "com.tari.base_layer.wallet.payment_reference.v1.payment_reference"
	var buf [160]byte
	b := appendHashPart(buf[:0], []byte(label))
	b = appendHashPart(b, block[:])
	return blake2b.Sum256(appendHashPart(b, output[:]))
}

// Domains holds the network-specific prefixes for Tari V0 transaction hashes.
type Domains struct {
	kernel, input, output []byte
}

func New(network uint32) Domains {
	tag := func(name string) []byte {
		s := "com.tari.base_layer.core.transactions.v0.transaction_" + name + ".n" + strconv.FormatUint(uint64(network), 10)
		return appendHashPart(nil, []byte(s))
	}
	return Domains{tag("kernel"), tag("input"), tag("output")}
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

func (d Domains) Kernel(k *tg.TransactionKernel) ([32]byte, error) {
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

func (d Domains) outputHash(o outputData, proofHash []byte) ([32]byte, error) {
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

// SpentOutput reconstructs the hash of the creating output from the
// full fields Tari supplies with its input. This is distinct from the
// input hash, which includes the unlocking script and signature.
func (d Domains) SpentOutput(in *tg.TransactionInput) ([32]byte, error) {
	if in == nil || in.Version != 0 || len(in.OutputHash) != 0 {
		return [32]byte{}, errors.New("missing full V0 spent output")
	}
	return d.outputHash(in, in.RangeproofHash)
}

func (d Domains) Input(in *tg.TransactionInput) ([32]byte, error) {
	spent, err := d.SpentOutput(in)
	if err != nil {
		return [32]byte{}, err
	}
	return d.inputDigest(in, spent)
}

// VerifiedSpend binds a spend to the exact input the node reported.
// Validate the input tree as well before publishing the block.
func (d Domains) VerifiedSpend(in *tg.TransactionInput) ([32]byte, error) {
	spent, err := d.SpentOutput(in)
	if err != nil {
		return [32]byte{}, err
	}
	digest, err := d.inputDigest(in, spent)
	if err != nil {
		return [32]byte{}, err
	}
	if len(in.Hash) != 32 || digest != [32]byte(in.Hash) {
		return [32]byte{}, errors.New("input hash mismatch")
	}
	return spent, nil
}

func (d Domains) inputDigest(in *tg.TransactionInput, spent [32]byte) ([32]byte, error) {
	var buf [1024]byte
	b := append(buf[:0], d.input...)
	b, err := addSignature(append(b, byte(in.Version)), in.ScriptSignature)
	if err != nil {
		return [32]byte{}, err
	}
	b = appendScriptBytes(b, in.InputData)
	return blake2b.Sum256(append(b, spent[:]...)), nil
}

func (d Domains) Output(o *tg.TransactionOutput) ([32]byte, error) {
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
