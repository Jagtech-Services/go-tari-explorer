package db

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"math"

	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	"github.com/jackc/pgx/v5"
)

// PaymentIndex is all-or-nothing for one block. Both slices follow wire
// order. Spent contains the hashes of creating outputs, not input hashes.
// An absent index is distinct from a block with no spends.
type PaymentIndex struct {
	Created []Receipt
	Spent   [][]byte
}

type Receipt struct {
	Reference  []byte
	OutputHash []byte
	Minimum    uint64
}

func (r IndexedBlock) validatePayments() error {
	p := r.Payments
	if p == nil {
		return nil
	}
	height := r.Block.Height
	if len(p.Created) != len(r.Outputs) || len(p.Spent) > math.MaxInt32 {
		return fmt.Errorf("db: inconsistent payment counts at %d", height)
	}
	h, err := hex.DecodeString(r.Block.Hash)
	if err != nil || len(h) != 32 {
		return fmt.Errorf("db: invalid payment block at %d", height)
	}
	for i, x := range p.Created {
		if len(x.Reference) != 32 || len(x.OutputHash) != 32 || len(r.Outputs[i].Commitment) != 32 ||
			txhash.PaymentReference([32]byte(h), [32]byte(x.OutputHash)) != [32]byte(x.Reference) {
			return fmt.Errorf("db: invalid payment reference at %d.%d", height, i)
		}
	}
	for i, digest := range p.Spent {
		if len(digest) != 32 {
			return fmt.Errorf("db: invalid spent output hash at %d.%d", height, i)
		}
	}
	return nil
}

// PaymentStart returns the beginning of the contiguous, payment-indexed
// suffix, or nil if no such suffix exists. Older isolated hits are useful,
// but they do not establish continuous spend coverage.
func (d *DB) PaymentStart(ctx context.Context, s ChainState) (*uint64, error) {
	if !s.Initialized {
		return nil, nil
	}
	var gap *uint64
	if err := d.reader(ctx).QueryRow(ctx, `SELECT max(height) FROM blocks WHERE payment_input_count IS NULL`).Scan(&gap); err != nil {
		return nil, err
	}
	start := s.Start
	if gap != nil {
		if *gap >= s.Height {
			return nil, nil
		}
		start = *gap + 1
	}
	return &start, nil
}

// IndexedPayment includes positive evidence only. A nil spend does not
// describe the live UTXO set, even when the local coverage is complete.
type IndexedPayment struct {
	Receipt
	Height         uint64
	Hash           []byte
	Timestamp      uint64
	Commitment     []byte
	Burned         bool
	SpentHeight    *uint64
	SpentHash      []byte
	SpentTimestamp *uint64
}

// FindPaymentByReference follows the original output hash across blocks.
// A spend in the creating block is possible, including at genesis.
// Return an ambiguity if a second creation or spend could also match.
func (d *DB) FindPaymentByReference(ctx context.Context, ref []byte) (IndexedPayment, error) {
	rows, err := d.reader(ctx).Query(ctx, `
 SELECT o.block_height,decode(b.hash,'hex'),b."timestamp",o.output_hash,
        o.commitment,o.minimum_value_promise,o.output_type=2,
        s.block_height,decode(sb.hash,'hex'),sb."timestamp",
        b.payment_input_count IS NOT NULL AND (s.block_height IS NULL OR s.input_index < sb.payment_input_count)
 FROM (SELECT block_height, output_hash, commitment, minimum_value_promise, output_type
       FROM outputs WHERE payment_reference=$1 LIMIT 2) o
 JOIN blocks b ON b.height=o.block_height
 LEFT JOIN LATERAL (SELECT block_height,input_index FROM output_spends
                    WHERE output_hash=o.output_hash AND block_height>=o.block_height LIMIT 2) s ON true
 LEFT JOIN blocks sb ON sb.height=s.block_height
 LIMIT 2`, ref)
	if err != nil {
		return IndexedPayment{}, fmt.Errorf("db: payment search: %w", err)
	}
	return pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (IndexedPayment, error) {
		var m IndexedPayment
		var complete bool
		if err := row.Scan(&m.Height, &m.Hash, &m.Timestamp, &m.OutputHash, &m.Commitment, &m.Minimum, &m.Burned,
			&m.SpentHeight, &m.SpentHash, &m.SpentTimestamp, &complete); err != nil {
			return m, err
		}
		if !complete || len(m.Hash) != 32 || len(m.OutputHash) != 32 || len(m.Commitment) != 32 || m.Timestamp == 0 ||
			(m.SpentHeight != nil && (m.Burned || len(m.SpentHash) != 32 || m.SpentTimestamp == nil || *m.SpentTimestamp == 0)) {
			return m, ErrStaleChain
		}
		check := txhash.PaymentReference([32]byte(m.Hash), [32]byte(m.OutputHash))
		if !bytes.Equal(check[:], ref) {
			return m, ErrStaleChain
		}
		m.Reference = check[:]
		return m, nil
	})
}
