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
		"integer":       "kernel_count output_count payment_input_count",
		"numeric(20,0)": "difficulty nonce adjusted_difficulty achieved_difficulty reward_micro_minotari",
		"bytea":         "output_mr block_output_mr kernel_mr input_mr total_kernel_offset total_script_offset validator_node_mr pow_data",
	},
	"kernels":                       {"bigint": "block_height features fee lock_height", "integer": "kernel_index", "bytea": "excess excess_sig_nonce excess_sig_signature hash"},
	"outputs":                       {"bigint": "block_height", "integer": "output_index features_version output_type", "numeric(20,0)": "maturity minimum_value_promise", "bytea": "coinbase_extra commitment output_hash payment_reference"},
	"output_spends":                 {"bigint": "block_height", "integer": "input_index", "bytea": "output_hash"},
	"block_kernels":                 {"bigint": "block_height total_fee", "integer": "kernel_count"},
	"chain_state":                   {"boolean": "singleton", "bigint": "revision start_height tip_height pending_height", "text": "genesis_hash tip_hash accumulated_work quarantine_reason pending_hash pending_work", "timestamp with time zone": "verified_at"},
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
	// Keep catalog validation to two round trips even for a readiness scrape.
	var valid bool
	if err := q.QueryRow(ctx, publicationSchemaSQL).Scan(&valid); err != nil {
		return fmt.Errorf("db: check publication constraints: %w", err)
	}
	if !valid {
		return fmt.Errorf("db: missing required index or publication constraint")
	}

	return nil
}
func (d *DB) CheckSchema(ctx context.Context) error { return checkSchema(ctx, d.Pool) }

// Names alone are insufficient after a restore. Require real leading B-tree
// keys and the mixed ASC/DESC order (or its reverse) for latest-per-algorithm
// seeks. Equality on both columns can use either key order. PostgreSQL
// ON CONFLICT also infers the exact unique key in either order.
// A matching deferred arbiter would prevent the snapshot writer succeeding.
//
// Match each FK's column pair, action and enabled internal triggers. A restore
// may leave the validated FK in the catalog but its triggers disabled. The
// pg_trigger flags 5, 9 and 17 denote AFTER ROW INSERT, DELETE and UPDATE.
const publicationSchemaSQL = `
 WITH required(rel, pk, fk) AS (VALUES
    ('blocks'::regclass, '{height}'::name[], NULL::name),
    ('chain_state', '{singleton}', 'tip_height'),
    ('kernels', '{block_height,kernel_index}', 'block_height'),
    ('outputs', '{block_height,output_index}', 'block_height'),
    ('output_spends','{block_height,input_index}','block_height'),
    ('block_kernels', '{block_height}', 'block_height')
 ), needed(rel, k1, k2, kind) AS (VALUES
    ('kernels'::regclass,'excess_sig_signature'::name,NULL::name,'seek'),
    ('kernels','excess_sig_nonce','excess_sig_signature','seek'),
    ('outputs','commitment',NULL,'seek'),
    ('outputs','payment_reference',NULL,'seek'),
    ('output_spends','output_hash','block_height','by_hash'),
    ('blocks','height',NULL,'gap'),
    ('blocks','pow_algo','height','latest'),
    ('mempool_snapshots','snapshot_time',NULL,'seek'),
    ('template_difficulty_snapshots','parent_hash','height','seek'),
    ('template_difficulty_snapshots','recorded_at',NULL,'seek'),
    ('template_difficulty_snapshots','height',NULL,'seek'),
    ('template_difficulty_snapshots','algo','height','latest'),
    ('template_difficulty_snapshots','algo','height','arbiter'),
    ('difficulty_snapshots','height',NULL,'seek'),
    ('difficulty_snapshots','algo','height','latest'),
    ('difficulty_snapshots','algo','height','arbiter')
 ), usable AS MATERIALIZED (
    SELECT i.indrelid AS rel, a.attname AS k1, b.attname AS k2,
           i.indisunique AND i.indnkeyatts=2 AS pair_unique, i.indimmediate,
           pg_get_expr(i.indpred,i.indrelid) AS predicate,
           (i.indoption[0]=0 AND i.indoption[1]=3 OR
            i.indoption[0]=3 AND i.indoption[1]=0) AS mixed_order
    FROM (SELECT DISTINCT rel FROM needed) r
    JOIN pg_index i ON i.indrelid=r.rel
    JOIN pg_class c ON c.oid=i.indexrelid
    JOIN pg_attribute a ON a.attrelid=r.rel AND a.attnum=i.indkey[0]
      AND a.attcollation=i.indcollation[0]
    LEFT JOIN pg_attribute b ON b.attrelid=r.rel AND i.indnkeyatts>=2
      AND b.attnum=i.indkey[1] AND b.attcollation=i.indcollation[1]
    WHERE c.relam=(SELECT oid FROM pg_am WHERE amname='btree')
      AND i.indisvalid AND i.indisready AND i.indislive
      AND (i.indpred IS NULL
           OR (i.indrelid='outputs'::regclass AND a.attname='payment_reference'
               AND pg_get_expr(i.indpred,i.indrelid)='(payment_reference IS NOT NULL)')
           OR (i.indrelid='blocks'::regclass AND a.attname='height'
               AND pg_get_expr(i.indpred,i.indrelid)='(payment_input_count IS NULL)'))
      AND i.indclass[0] IN (SELECT oid FROM pg_opclass WHERE opcdefault)
      AND (i.indnkeyatts<2 OR i.indclass[1] IN (SELECT oid FROM pg_opclass WHERE opcdefault))
 )
 SELECT current_setting('session_replication_role') <> 'replica' AND EXISTS (
   SELECT FROM pg_attribute a
   WHERE a.attrelid='chain_state'::regclass AND a.attname='singleton'
     AND a.attnotnull AND NOT a.atthasdef AND NOT a.attisdropped
 ) AND EXISTS (
   SELECT FROM pg_constraint p
   WHERE p.conrelid='chain_state'::regclass AND p.contype='c'
     AND p.conname='chain_state_pending_tip' AND p.convalidated AND p.conenforced
     AND p.conkey @> ARRAY(SELECT a.attnum FROM pg_attribute a
       WHERE a.attrelid=p.conrelid AND a.attname IN
        ('pending_height','pending_hash','pending_work','tip_height','accumulated_work','verified_at'))
 ) AND NOT EXISTS (
   SELECT FROM required r
   WHERE NOT EXISTS (
     SELECT FROM pg_constraint p
     WHERE p.conrelid=r.rel AND p.contype='p' AND NOT p.condeferrable
       AND p.conkey=ARRAY(
         SELECT a.attnum FROM unnest(r.pk) WITH ORDINALITY k(col,pos)
         JOIN pg_attribute a ON a.attrelid=r.rel AND a.attname=k.col ORDER BY k.pos)
   ) OR (r.fk IS NOT NULL AND NOT EXISTS (
     SELECT FROM pg_constraint f
     JOIN pg_attribute src ON src.attrelid=f.conrelid AND src.attname=r.fk
     JOIN pg_attribute dst ON dst.attrelid=f.confrelid AND dst.attname='height'
     WHERE f.contype='f' AND f.convalidated AND f.conenforced
       AND f.conrelid=r.rel AND f.conkey=ARRAY[src.attnum]
       AND f.confrelid='blocks'::regclass AND f.confkey=ARRAY[dst.attnum]
       AND (SELECT count(*)=4 AND bool_and(t.tgenabled IN ('O','A'))
                   AND bool_or(t.tgrelid=f.conrelid AND t.tgtype=5)
                   AND bool_or(t.tgrelid=f.conrelid AND t.tgtype=17)
                   AND bool_or(t.tgrelid=f.confrelid AND t.tgtype=9)
                   AND bool_or(t.tgrelid=f.confrelid AND t.tgtype=17)
            FROM pg_trigger t WHERE t.tgconstraint=f.oid AND t.tgisinternal)
       AND CASE WHEN r.rel='chain_state'::regclass
                THEN f.confdeltype='a' AND f.condeferrable AND f.condeferred
                ELSE f.confdeltype='c' END
   ))
 ) AND NOT EXISTS (
   SELECT FROM needed n WHERE NOT CASE WHEN n.kind='arbiter' THEN
     COALESCE((
       SELECT bool_and(u.indimmediate) FROM usable u
       WHERE u.rel=n.rel AND u.pair_unique
         AND ((u.k1=n.k1 AND u.k2=n.k2) OR (u.k1=n.k2 AND u.k2=n.k1))
     ),false)
   ELSE EXISTS (
     SELECT FROM usable u WHERE u.rel=n.rel AND (
       (u.k1=n.k1 AND (n.k2 IS NULL OR u.k2=n.k2) AND (n.kind IN ('seek','by_hash') OR (n.kind='latest' AND u.mixed_order) OR (n.kind='gap' AND u.predicate='(payment_input_count IS NULL)')))
       OR (n.kind='seek' AND u.k1=n.k2 AND u.k2=n.k1)
     )
   ) END
 )`
