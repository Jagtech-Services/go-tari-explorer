package reconcile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"golang.org/x/crypto/blake2b"
)

const (
	kernelTree = "com.tari.base_layer.core.kernel_mmr.v1"
	bodyTree   = "com.tari.base_layer.core.input_mmr.v1"
	payRefTag  = "com.tari.base_layer.wallet.payment_reference.v1.payment_reference"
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

// Only the kernel tree is cumulative. The output tree consumes coinbase
// leaves followed by one root for all other outputs, even if empty.
func checkBody(d txhash.Domains, b *tg.Block, kernels *txhash.Peaks) error {
	h, body := b.Header, b.Body
	for i, k := range body.Kernels {
		leaf, err := d.Kernel(k)
		if err != nil {
			return fmt.Errorf("kernel %d: %w", i, err)
		}
		if !bytes.Equal(leaf[:], k.Hash) {
			return fmt.Errorf("kernel hash mismatch at index %d", i)
		}
		if kernels != nil {
			kernels.Push(kernelTree, leaf)
		}
	}
	if kernels != nil {
		root := kernels.Root(kernelTree)
		if h.KernelMmrSize != kernels.Leaves() || !bytes.Equal(root[:], h.KernelMr) {
			return errors.New("cumulative kernel root mismatch")
		}
	}
	var inputs, normal, outputs txhash.Peaks
	for i, in := range body.Inputs {
		leaf, err := d.Input(in)
		if err != nil {
			return fmt.Errorf("input %d: %w", i, err)
		}
		if !bytes.Equal(leaf[:], in.Hash) {
			return fmt.Errorf("input hash mismatch at index %d", i)
		}
		inputs.Push(bodyTree, leaf)
	}
	root := inputs.Root(bodyTree)
	if !bytes.Equal(root[:], h.InputMr) {
		return errors.New("input root mismatch")
	}
	for i, o := range body.Outputs {
		leaf, err := d.Output(o)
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
			outputs.Push(bodyTree, leaf)
		} else {
			normal.Push(bodyTree, leaf)
		}
	}
	outputs.Push(bodyTree, normal.Root(bodyTree))
	root = outputs.Root(bodyTree)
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

func (p *bodyProofs) verify(d txhash.Domains, block *tg.Block, kernels *txhash.Peaks) error {
	if err := checkBody(d, block, kernels); err != nil {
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
