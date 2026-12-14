package db

import (
	"context"
	"errors"
	"fmt"
)

// An interrupted data-only restore can leave child rows even when the
// checkpoint and blocks are absent. Never serve that state as a fresh index
// or let the first publication overwrite those rows. Observations have a
// separate lifecycle and do not establish canonical coverage.
const emptyHistorySQL = `SELECT NOT EXISTS(SELECT FROM blocks)
 AND NOT EXISTS(SELECT FROM kernels) AND NOT EXISTS(SELECT FROM outputs)
 AND NOT EXISTS(SELECT FROM output_spends) AND NOT EXISTS(SELECT FROM block_kernels)`

// A restore can leave child rows beyond the checkpoint even if the
// catalog lists foreign keys. A scan driven by blocks misses those rows.
// Ask for each extreme directly. A generic plan for NOT EXISTS(height < $1)
// can do a full scan on every hit when the bound has no exceptions.
// Empty child tables are valid. $1 and $2 are inclusive.
const validChildBounds = `(
 coalesce((SELECT min(block_height) FROM kernels) >= $1,true)
 AND coalesce((SELECT max(block_height) FROM kernels) <= $2,true)
 AND coalesce((SELECT min(block_height) FROM output_spends) >= $1,true)
 AND coalesce((SELECT max(block_height) FROM output_spends) <= $2,true)
 AND coalesce((SELECT min(block_height) FROM outputs) >= $1,true)
 AND coalesce((SELECT max(block_height) FROM outputs) <= $2,true)
 AND coalesce((SELECT min(block_height) FROM block_kernels) >= $1,true)
 AND coalesce((SELECT max(block_height) FROM block_kernels) <= $2,true)
)`

// AuditCoverage checks a restored or running database in one read-only
// snapshot. It cannot attest to the source of a cryptographically valid fork.
// Compare its boundaries and hashes with a separate archival peer as well.
func (d *DB) AuditCoverage(ctx context.Context) (ChainState, error) {
	var s ChainState
	err := d.ReadSnapshot(ctx, func(ctx context.Context) error {
		q := d.reader(ctx)
		var err error
		if err = checkSchema(ctx, q); err != nil {
			return err
		}
		s, err = readChain(ctx, q)
		if err != nil {
			return err
		}
		if !s.Initialized || s.Quarantined || s.Start > s.Height {
			return errors.New("db: no active verified interval")
		}
		var contained bool
		if err := q.QueryRow(ctx, "SELECT "+validChildBounds, s.Start, s.Height).Scan(&contained); err != nil {
			return fmt.Errorf("db: audit child bounds: %w", err)
		}
		if !contained {
			return errors.New("db: child rows outside the indexed interval")
		}
		var count, distinct uint64
		var bad *int64
		err = q.QueryRow(ctx, `
 WITH k AS (
  SELECT block_height, count(*) n, min(kernel_index) first_idx, max(kernel_index) last_idx
  FROM kernels GROUP BY block_height
 ), o AS (
  SELECT block_height, count(*) n, min(output_index) first_idx, max(output_index) last_idx,
         bool_or(output_type=1) AS coinbase, count(payment_reference) receipts
  FROM outputs GROUP BY block_height
 ), sp AS (
  SELECT block_height,count(*) n,min(input_index) first_idx,max(input_index) last_idx
  FROM output_spends GROUP BY block_height
 ), b AS (
  SELECT *, lag(hash) OVER (ORDER BY height) AS expected_parent FROM blocks
 )
 SELECT count(*),count(DISTINCT b.hash),min(height) FILTER (WHERE
     height NOT BETWEEN $1 AND $2 OR
     (height=$2 AND hash<>$3) OR (height=0 AND hash<>$4) OR
     (height>$1 AND prev_hash IS DISTINCT FROM expected_parent) OR
     hash='' OR pow_algo IS DISTINCT FROM CASE pow_algo_raw WHEN 0 THEN 'RXM' WHEN 1 THEN 'SHA3X' WHEN 2 THEN 'RXT' WHEN 3 THEN 'C29' END OR
     coalesce(k.n,0)<>kernel_count OR k.first_idx<0 OR k.last_idx>=kernel_count OR
     coalesce(o.n,0)<>output_count OR o.first_idx<0 OR o.last_idx>=output_count OR
     coalesce(o.receipts,0)<>CASE WHEN b.payment_input_count IS NULL THEN 0 ELSE output_count END OR
     coalesce(sp.n,0)<>coalesce(b.payment_input_count,0) OR sp.first_idx<0 OR sp.last_idx>=b.payment_input_count OR
     (height>0 AND (kernel_count=0 OR o.coinbase IS NOT TRUE OR
        reward_micro_minotari<=0 OR difficulty<=0 OR achieved_difficulty IS NULL OR
        adjusted_difficulty<difficulty OR achieved_difficulty<coalesce(adjusted_difficulty,difficulty))))
 FROM b LEFT JOIN k ON k.block_height=b.height LEFT JOIN o ON o.block_height=b.height LEFT JOIN sp ON sp.block_height=b.height
 `, s.Start, s.Height, s.Hash, s.GenesisHash).Scan(&count, &distinct, &bad)
		if err != nil {
			return fmt.Errorf("db: audit coverage: %w", err)
		}
		if bad != nil {
			return fmt.Errorf("db: inconsistent parent, identity, children or measurements at height %d", *bad)
		}
		if count != s.Height-s.Start+1 || count != distinct {
			return fmt.Errorf("db: interval [%d,%d] has %d blocks and %d distinct hashes", s.Start, s.Height, count, distinct)
		}
		return nil
	})
	return s, err
}
