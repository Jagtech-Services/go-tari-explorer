package db

import (
	"context"
	"errors"
)

// ServingState checks the ends of the published interval and the child
// relations in the same snapshot as the response. These are index seeks,
// not a replacement for the full restore and scheduled coverage audits.
func (d *DB) ServingState(ctx context.Context) (ChainState, error) {
	var state ChainState
	err := d.ReadSnapshot(ctx, func(ctx context.Context) error {
		q := d.reader(ctx)
		s, err := readChain(ctx, q)
		if err != nil {
			return err
		}
		if s.Quarantined {
			state = s
			return nil
		}
		var valid bool
		if !s.Initialized {
			err = q.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM blocks)
    AND NOT EXISTS(SELECT FROM kernels) AND NOT EXISTS(SELECT FROM outputs)
    AND NOT EXISTS(SELECT FROM block_kernels)`).Scan(&valid)
		} else if s.Start <= s.Height && s.Revision > 0 {
			err = q.QueryRow(ctx, servingBounds, s.Start, s.Height, s.Hash, s.GenesisHash).Scan(&valid)
		}
		if err != nil {
			return err
		}
		if !valid {
			return errors.New("db: checkpoint boundaries differ from stored history")
		}
		state = s
		return nil
	})
	return state, err
}

const servingBounds = `SELECT (SELECT min(height) FROM blocks) IS NOT DISTINCT FROM $1
    AND (SELECT max(height) FROM blocks) IS NOT DISTINCT FROM $2
    AND EXISTS(SELECT FROM blocks WHERE height=$2 AND hash=$3)
    AND NOT EXISTS(SELECT FROM blocks WHERE height=0 AND hash<>$4)
    AND (` + validChildBounds + `)`

// CheckBlockSpan validates the requested page, its incoming and outgoing
// links and its child counts. Call inside the same ReadSnapshot as the
// checkpoint and page read. No table-wide count or unbounded history scan.
func (d *DB) CheckBlockSpan(ctx context.Context, s ChainState, lo, hi uint64) error {
	if !s.Initialized || s.Quarantined || lo > hi || lo < s.Start || hi > s.Height || hi-lo >= 1000 {
		return ErrStaleChain
	}
	var valid bool
	err := d.reader(ctx).QueryRow(ctx, `
 SELECT count(*)=$2::bigint-$1::bigint+1 AND bool_and(
     b.hash<>'' AND (b.height=$3 OR EXISTS(
       SELECT FROM blocks p WHERE p.height=b.height-1 AND p.hash=b.prev_hash))
     AND (b.height<>$2 OR b.height=$4 OR EXISTS(
       SELECT FROM blocks n WHERE n.height=b.height+1 AND n.prev_hash=b.hash))
     AND (SELECT count(*)=b.kernel_count AND coalesce(bool_and(kernel_index>=0 AND kernel_index<b.kernel_count),true)
          FROM kernels WHERE block_height=b.height)
     AND (SELECT count(*)=b.output_count AND coalesce(bool_and(output_index>=0 AND output_index<b.output_count),true)
          AND count(payment_reference)=CASE WHEN b.payment_input_count IS NULL THEN 0 ELSE b.output_count END
          FROM outputs WHERE block_height=b.height)
     AND (SELECT count(*)=coalesce(b.payment_input_count,0)
          AND coalesce(bool_and(input_index>=0 AND input_index<b.payment_input_count),true)
          FROM output_spends WHERE block_height=b.height))
 FROM blocks b WHERE b.height BETWEEN $1 AND $2`, lo, hi, s.Start, s.Height).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrStaleChain
	}
	return nil
}

// CheckHeaderSpan verifies the contiguous slice behind a summary or chart,
// including the parent just outside the window used to compute block time.
// Avoid per-height lookups and child scans on potentially large chart windows.
func (d *DB) CheckHeaderSpan(ctx context.Context, s ChainState, from, to uint64) error {
	if s.Quarantined || from > to {
		return ErrStaleChain
	}
	if !s.Initialized || to < s.Start || from > s.Height {
		return nil
	}
	lo, hi := max(s.Start, from), min(s.Height, to)
	if lo > s.Start {
		lo--
	}
	if hi < s.Height {
		hi++
	}
	var valid bool
	err := d.reader(ctx).QueryRow(ctx, `
  SELECT count(*)=$2::bigint-$1::bigint+1 AND bool_and(
      hash<>'' AND (height=$1 OR prev_hash IS NOT DISTINCT FROM expected_parent))
  FROM (
    SELECT height, hash, prev_hash, lag(hash) OVER (ORDER BY height) AS expected_parent
    FROM blocks WHERE height BETWEEN $1 AND $2
  ) window_rows`, lo, hi).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrStaleChain
	}
	return nil
}

// CheckOutputAt confines payment evidence to the claimed creating block.
// A commitment elsewhere in history cannot substantiate this link.
func (d *DB) CheckOutputAt(ctx context.Context, height uint64, commitment []byte) error {
	var ok bool
	if err := d.reader(ctx).QueryRow(ctx, `SELECT count(*)=1 FROM outputs
        WHERE block_height=$1 AND commitment=$2`, height, commitment).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return ErrStaleChain
	}
	return nil
}
