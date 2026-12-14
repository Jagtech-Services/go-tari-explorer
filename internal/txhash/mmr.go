package txhash

import (
	"errors"
	"math/bits"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"golang.org/x/crypto/blake2b"
)

const bodyTree = "com.tari.base_layer.core.input_mmr.v1"

func hashPair(domain string, left, right [32]byte) [32]byte {
	var block [144]byte
	b := appendHashPart(block[:0], []byte(domain))
	b = appendHashPart(b, left[:])
	return blake2b.Sum256(appendHashPart(b, right[:]))
}

// Peaks stores the occupied peaks in a Tari Merkle mountain range. Each one bit in the leaf count
// denotes a complete subtree. The root hashes peaks left to right.
type Peaks struct {
	leaves uint64
	nodes  [64][32]byte
}

func (p *Peaks) Push(domain string, leaf [32]byte) {
	n := bits.TrailingZeros64(^p.leaves)
	for i := 0; i < n; i++ {
		leaf = hashPair(domain, p.nodes[i], leaf)
	}
	p.nodes[n] = leaf
	p.leaves++
}

func (p *Peaks) Root(domain string) [32]byte {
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

func (p *Peaks) Leaves() uint64 { return p.leaves }

// BlockRoots combines already verified transaction hashes. The output
// tree has one leaf per coinbase followed by the root of all remaining
// outputs, including an empty root when the block contains only coinbases.
func BlockRoots(body *tg.AggregateBody) (input, output [32]byte, err error) {
	var inputs, coinbase, others Peaks
	if body == nil {
		return input, output, errors.New("missing aggregate body")
	}
	for _, v := range body.Inputs {
		if len(v.GetHash()) != 32 {
			return input, output, errors.New("invalid input hash")
		}
		inputs.Push(bodyTree, [32]byte(v.Hash))
	}
	for _, v := range body.Outputs {
		if len(v.GetHash()) != 32 || v.Features == nil {
			return input, output, errors.New("invalid output hash or features")
		}
		dest := &others
		if v.Features.OutputType == uint32(tg.OutputType_COINBASE) {
			dest = &coinbase
		}
		dest.Push(bodyTree, [32]byte(v.Hash))
	}
	coinbase.Push(bodyTree, others.Root(bodyTree))
	return inputs.Root(bodyTree), coinbase.Root(bodyTree), nil
}
