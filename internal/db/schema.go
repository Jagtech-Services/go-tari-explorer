package db

import (
	"context"
	"fmt"
	"strings"
)

// A ledger alone cannot prove the objects survived a partial restore. Check
// physical types as well as names, including precision for wire uint64 values.
var requiredColumns = map[string]map[string]string{
	"blocks": {
		"bigint":        "height timestamp version pow_algo_raw kernel_mmr_size output_mmr_size validator_node_size",
		"text":          "hash prev_hash pow_algo pool_tag",
		"integer":       "kernel_count output_count",
		"numeric(20,0)": "difficulty nonce adjusted_difficulty achieved_difficulty reward_micro_minotari",
		"bytea":         "output_mr block_output_mr kernel_mr input_mr total_kernel_offset total_script_offset validator_node_mr pow_data",
	},
	"kernels":                       {"bigint": "block_height features fee lock_height", "integer": "kernel_index", "bytea": "excess excess_sig_nonce excess_sig_signature hash"},
	"outputs":                       {"bigint": "block_height", "integer": "output_index features_version output_type", "numeric(20,0)": "maturity", "bytea": "coinbase_extra commitment"},
	"block_kernels":                 {"bigint": "block_height total_fee", "integer": "kernel_count"},
	"chain_state":                   {"boolean": "singleton", "bigint": "revision start_height tip_height", "text": "genesis_hash tip_hash accumulated_work quarantine_reason", "timestamp with time zone": "verified_at"},
	"difficulty_snapshots":          {"bigint": "id height", "text": "algo", "numeric(20,0)": "difficulty adjusted_difficulty", "timestamp with time zone": "recorded_at"},
	"template_difficulty_snapshots": {"bigint": "id height", "text": "algo parent_hash", "numeric(20,0)": "target_difficulty reward", "timestamp with time zone": "recorded_at"},
	"mempool_snapshots":             {"bigint": "id unconfirmed_weight", "integer": "unconfirmed_txs reorg_txs", "timestamp with time zone": "snapshot_time"},
}

func checkSchema(ctx context.Context, q reader) error {
	var tables []string
	for name := range requiredColumns {
		tables = append(tables, name)
	}
	rows, err := q.Query(ctx, `SELECT t, a.attname, format_type(a.atttypid,a.atttypmod)
 FROM unnest($1::text[]) AS t JOIN pg_attribute a ON a.attrelid=to_regclass(t)
 WHERE a.attnum>0 AND NOT a.attisdropped`, tables)
	if err != nil {
		return fmt.Errorf("db: inspect schema: %w", err)
	}
	defer rows.Close()
	got := make(map[string]string)
	for rows.Next() {
		var table, col, typ string
		if err := rows.Scan(&table, &col, &typ); err != nil {
			return err
		}
		got[table+"."+col] = typ
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for table, spec := range requiredColumns {
		for typ, cols := range spec {
			for _, col := range strings.Fields(cols) {
				key := table + "." + col
				if got[key] != typ {
					return fmt.Errorf("db: schema mismatch on %s: expected %s, found %q", key, typ, got[key])
				}
			}
		}
	}
	// These constraints are part of publication semantics. In particular,
	// switching branches relies on cascading orphan removal.
	var valid bool
	if err := q.QueryRow(ctx, `SELECT
  (SELECT count(*)=4 FROM pg_constraint WHERE contype='p' AND conrelid=ANY(ARRAY['blocks'::regclass,'chain_state'::regclass,'kernels'::regclass,'outputs'::regclass])) AND
  (SELECT count(DISTINCT conrelid)=3 FROM pg_constraint WHERE contype='f' AND convalidated AND confdeltype='c' AND confrelid='blocks'::regclass AND conrelid IN ('kernels'::regclass,'outputs'::regclass,'block_kernels'::regclass)) AND
  EXISTS(SELECT FROM pg_constraint WHERE contype='f' AND convalidated AND condeferrable AND condeferred AND conrelid='chain_state'::regclass AND confrelid='blocks'::regclass) AND
  NOT EXISTS(SELECT FROM unnest($1::text[]) AS name LEFT JOIN pg_index ON indexrelid=to_regclass(name) WHERE indisvalid IS DISTINCT FROM TRUE)`, []string{
		"idx_kernels_excess_sig_signature", "idx_kernels_excess_sig_full", "idx_outputs_commitment", "idx_blocks_algo_latest", "idx_template_parent", "idx_difficulty_height", "idx_template_height", "idx_mempool_snapshots_snapshot_time",
	}).Scan(&valid); err != nil {
		return fmt.Errorf("db: check publication constraints: %w", err)
	}
	if !valid {
		return fmt.Errorf("db: missing required index or publication constraint")
	}

	return nil
}
func (d *DB) CheckSchema(ctx context.Context) error { return checkSchema(ctx, d.Pool) }
