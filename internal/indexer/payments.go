package indexer

import (
	"bytes"
	"fmt"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

// Public archives must supply the complete output preimages. Some test
// networks have no payment reference support. Leave their coverage unknown
// unless the node supplies hashes or references.
func projectPayments(network uint32, public bool, b *tg.Block) (*db.PaymentIndex, error) {
	if !public {
		present := false
		for _, o := range b.Body.Outputs {
			if len(o.GetPaymentReference()) != 0 || len(o.GetHash()) != 0 {
				present = true
				break
			}
		}
		if !present {
			return nil, nil
		}
	}
	if len(b.Header.Hash) != 32 {
		return nil, fmt.Errorf("indexer: invalid payment block hash at %d", b.Header.Height)
	}
	d := txhash.New(network)
	p := new(db.PaymentIndex)
	for i, o := range b.Body.Outputs {
		h, err := d.Output(o)
		if err != nil {
			return nil, fmt.Errorf("indexer: payment output %d.%d: %w", b.Header.Height, i, err)
		}
		if !bytes.Equal(o.Hash, h[:]) {
			return nil, fmt.Errorf("indexer: output hash mismatch at %d.%d", b.Header.Height, i)
		}
		ref := txhash.PaymentReference([32]byte(b.Header.Hash), h)
		if len(o.PaymentReference) != 0 && !bytes.Equal(ref[:], o.PaymentReference) {
			return nil, fmt.Errorf("indexer: payment reference mismatch at %d.%d", b.Header.Height, i)
		}
		p.Created = append(p.Created, db.Receipt{Reference: ref[:], OutputHash: h[:], Minimum: o.MinimumValuePromise})
	}
	for i, in := range b.Body.Inputs {
		h, err := d.VerifiedSpend(in)
		if err != nil {
			return nil, fmt.Errorf("indexer: spent output %d.%d: %w", b.Header.Height, i, err)
		}
		p.Spent = append(p.Spent, h[:])
	}
	inputs, outputs, err := txhash.BlockRoots(b.Body)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(inputs[:], b.Header.InputMr) || !bytes.Equal(outputs[:], b.Header.BlockOutputMr) {
		return nil, fmt.Errorf("indexer: payment body roots do not match header at %d", b.Header.Height)
	}
	return p, nil
}
