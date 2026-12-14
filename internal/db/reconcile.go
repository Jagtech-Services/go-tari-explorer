package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ReconciliationCheckpoint checks global coverage boundaries in a short
// read-only snapshot. Range reads validate interior heights and child rows.
func (d *DB) ReconciliationCheckpoint(ctx context.Context) (ChainState, error) {
	var s ChainState
	err := d.ReadSnapshot(ctx, func(ctx context.Context) error {
		q := d.reader(ctx)
		if err := checkSchema(ctx, q); err != nil {
			return err
		}
		var err error
		s, err = d.ServingState(ctx)
		if err != nil {
			return err
		}
		if !s.Initialized || s.Quarantined || s.Start > s.Height || s.Revision == 0 {
			return errors.New("db: no active checkpoint")
		}
		return nil
	})
	return s, err
}

// SameCheckpoint includes readiness and provenance, even across a revision
// that merely refreshed the previous head. A frozen copy is expected.
func (s ChainState) SameCheckpoint(other ChainState) bool {
	a, b := s.VerifiedAt, other.VerifiedAt
	s.VerifiedAt, other.VerifiedAt = nil, nil
	return s == other && (a == b || a != nil && b != nil && a.Equal(*b))
}

// ReconciliationBatch reads all three ordered relations for an interval.
// Missing heights stay missing so the manifest can identify exact gaps. Each
// batch owns a short transaction and releases it before network or output I/O.
func (d *DB) ReconciliationBatch(ctx context.Context, expected ChainState, first, last uint64) (map[uint64]*IndexedBlock, error) {
	if first > last || first < expected.Start || last > expected.Height || last-first >= 1000 {
		return nil, errors.New("db: invalid reconciliation range")
	}
	blocks := make(map[uint64]*IndexedBlock, last-first+1)
	err := d.ReadSnapshot(ctx, func(ctx context.Context) error {
		q := d.reader(ctx)
		s, err := readChain(ctx, q)
		if err != nil {
			return err
		}
		if !s.SameCheckpoint(expected) {
			return ErrStaleChain
		}
		read := func(query string, scan func(pgx.Row) error) error {
			rows, err := q.Query(ctx, query, first, last)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				if err := scan(rows); err != nil {
					return err
				}
			}
			return rows.Err()
		}
		if err := read("SELECT "+blockColumns+" FROM blocks WHERE height BETWEEN $1 AND $2 ORDER BY height", func(row pgx.Row) error {
			block := new(IndexedBlock)
			if err := scanBlockRow(row, &block.Block); err != nil {
				return err
			}
			if blocks[block.Block.Height] != nil {
				return fmt.Errorf("db: duplicate height %d", block.Block.Height)
			}
			blocks[block.Block.Height] = block
			return nil
		}); err != nil {
			return err
		}
		if err := read("SELECT "+kernelColumns+" FROM kernels WHERE block_height BETWEEN $1 AND $2 ORDER BY block_height,kernel_index", func(row pgx.Row) error {
			var k Kernel
			if err := scanKernelRow(row, &k); err != nil {
				return err
			}
			b := blocks[k.BlockHeight]
			if b == nil {
				return fmt.Errorf("db: orphan kernel at %d", k.BlockHeight)
			}
			b.Kernels = append(b.Kernels, k)
			return nil
		}); err != nil {
			return err
		}
		return read("SELECT "+outputColumns+" FROM outputs WHERE block_height BETWEEN $1 AND $2 ORDER BY block_height,output_index", func(row pgx.Row) error {
			var o Output
			if err := scanOutputRow(row, &o); err != nil {
				return err
			}
			b := blocks[o.BlockHeight]
			if b == nil {
				return fmt.Errorf("db: orphan output at %d", o.BlockHeight)
			}
			b.Outputs = append(b.Outputs, o)
			return nil
		})
	})
	return blocks, err
}
