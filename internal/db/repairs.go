package db

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/jackc/pgx/v5"
)

// RepairTarget is a snapshot, not a row lock. RPCs run outside transactions.
// CoinbaseExtras contains every coinbase, including rows with an empty label.
type RepairTarget struct {
	Height             uint64
	Hash               string
	Timestamp          uint64
	Algo               uint64
	Difficulty         uint64
	Reward             uint64
	Adjusted, Achieved *uint64
	PoolTag            *string
	CoinbaseExtras     [][]byte
}

func (d *DB) RepairTargets(ctx context.Context, from, to uint64, withCoinbases bool) ([]RepairTarget, error) {
	return repairTargets(ctx, d.Pool, from, to, withCoinbases, false)
}

func repairTargets(ctx context.Context, q reader, from, to uint64, withCoinbases, lock bool) ([]RepairTarget, error) {
	if from > to || to-from >= 1000 {
		return nil, errors.New("db: invalid repair range")
	}
	fields, join := "true, NULL::bytea[]", ""
	if withCoinbases {
		// Count all outputs, not just coinbases. Missing child rows must never
		// silently convert a known tag to NULL or conceal a conflicting tag.
		fields = "o.complete, o.extras"
		join = ` CROSS JOIN LATERAL (
   SELECT count(*)=b.output_count AND
          coalesce(bool_and(output_index>=0 AND output_index<b.output_count),true) AS complete,
          array_agg(coinbase_extra ORDER BY output_index) FILTER (WHERE output_type=1) AS extras
   FROM outputs WHERE block_height=b.height
  ) o`
	}
	query := `SELECT b.height,b.hash,b.timestamp,b.pow_algo_raw,b.difficulty,b.reward_micro_minotari,
    b.adjusted_difficulty,b.achieved_difficulty,b.pool_tag,` + fields + `
    FROM blocks b` + join + ` WHERE b.height BETWEEN $1 AND $2 ORDER BY b.height`
	if lock {
		query += " FOR UPDATE OF b"
	}
	rows, err := q.Query(ctx, query, from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]RepairTarget, 0, to-from+1)
	for rows.Next() {
		var b RepairTarget
		var complete bool
		if err := rows.Scan(&b.Height, &b.Hash, &b.Timestamp, &b.Algo, &b.Difficulty, &b.Reward, &b.Adjusted, &b.Achieved, &b.PoolTag, &complete, &b.CoinbaseExtras); err != nil {
			return nil, err
		}
		if !complete || (withCoinbases && b.Height != 0 && len(b.CoinbaseExtras) == 0) {
			return nil, fmt.Errorf("db: incomplete output evidence at height %d", b.Height)
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if missing := to - from + 1 - uint64(len(out)); missing > 0 {
		return nil, fmt.Errorf("db: missing %d indexed heights in [%d,%d]", missing, from, to)
	}
	return out, nil
}

// ApplyRepairs updates just the requested column. The whole batch, including
// unchanged rows, must still match its original evidence. A revision change, including a
// concurrent append, invalidates the result. No remote call holds a DB lock.
func (d *DB) ApplyRepairs(ctx context.Context, expected ChainState, field string, before, after []RepairTarget, dryRun bool) (int, error) {
	if len(before) == 0 || len(before) != len(after) {
		return 0, errors.New("db: empty or inconsistent repair targets")
	}
	from, to := before[0].Height, before[len(before)-1].Height
	var batch pgx.Batch
	for i, b := range before {
		n := after[i]
		if n.Height != b.Height || n.Hash != b.Hash {
			return 0, ErrStaleChain
		}
		var old, value any
		switch field {
		case "reward_micro_minotari":
			if n.Height > 0 && n.Reward == 0 {
				return 0, fmt.Errorf("db: missing reward at height %d", n.Height)
			}
			old, value = b.Reward, n.Reward
		case "achieved_difficulty":
			if n.Achieved == nil || *n.Achieved == 0 {
				return 0, fmt.Errorf("db: missing achieved score at height %d", n.Height)
			}
			old, value = b.Achieved, n.Achieved
		case "adjusted_difficulty":
			if n.Height == 0 {
				continue
			}
			if n.Adjusted == nil || *n.Adjusted == 0 {
				return 0, fmt.Errorf("db: missing adjusted target at height %d", n.Height)
			}
			old, value = b.Adjusted, n.Adjusted
		case "pool_tag":
			old, value = b.PoolTag, n.PoolTag
		default:
			return 0, errors.New("db: invalid repair column")
		}
		if reflect.DeepEqual(old, value) {
			continue
		}
		// field has passed the closed allowlist above.
		batch.Queue("UPDATE blocks SET "+field+"=$3 WHERE height=$1 AND hash=$2", b.Height, b.Hash, value)
	}
	// A preview checks the checkpoint and all current values in one MVCC
	// snapshot. No row or publication locks are necessary until applying.
	opts := pgx.TxOptions{}
	if dryRun {
		opts = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	}
	err := pgx.BeginTxFunc(ctx, d.Pool, opts, func(tx pgx.Tx) error {
		var state ChainState
		var err error
		if dryRun {
			state, err = readChain(ctx, tx)
			if err == nil && !state.SameCheckpoint(expected) {
				return ErrStaleChain
			}
		} else {
			state, err = lockChain(ctx, tx, expected)
		}
		if err != nil {
			return err
		}
		if !state.Initialized || state.Quarantined || state.Start > from || state.Height < to {
			return ErrStaleChain
		}
		current, err := repairTargets(ctx, tx, from, to, field == "pool_tag", !dryRun)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, before) {
			return ErrStaleChain
		}
		if dryRun || batch.Len() == 0 {
			return nil
		}
		results := tx.SendBatch(ctx, &batch)
		defer results.Close()
		for range batch.Len() {
			tag, err := results.Exec()
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return ErrStaleChain
			}
		}
		if err := results.Close(); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE chain_state SET revision=revision+1 WHERE singleton")
		return err
	})
	if err != nil {
		return 0, err
	}
	return batch.Len(), nil
}
