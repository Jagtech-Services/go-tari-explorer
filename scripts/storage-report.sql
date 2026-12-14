-- One row per explorer relation on the session search_path. See
-- docs/retention.md for interpreting estimates and computing growth rates.
BEGIN READ ONLY;
SET LOCAL lock_timeout = '250ms';
SET LOCAL statement_timeout = '5s';
WITH wanted(relation) AS (
    VALUES ('blocks'), ('kernels'), ('outputs'), ('output_spends'), ('block_kernels'),
           ('chain_state'), ('difficulty_snapshots'),
           ('template_difficulty_snapshots'), ('mempool_snapshots'),
           ('schema_migrations')
)
SELECT transaction_timestamp() AT TIME ZONE 'UTC' AS observed_at_utc,
       w.relation, c.oid AS relation_oid,
       c.relkind AS relation_kind,
       CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END AS planner_rows,
       s.n_live_tup AS estimated_live_rows,
       s.n_dead_tup AS estimated_dead_rows,
       pg_table_size(c.oid) AS table_bytes,
       pg_indexes_size(c.oid) AS index_bytes,
       pg_total_relation_size(c.oid) AS total_bytes,
       s.n_tup_ins AS inserted, s.n_tup_upd AS updated, s.n_tup_del AS deleted,
       s.last_analyze, s.last_autoanalyze, s.last_vacuum, s.last_autovacuum,
       d.stats_reset AS database_stats_reset
FROM wanted w
LEFT JOIN pg_class c ON c.oid=to_regclass(w.relation)
LEFT JOIN pg_stat_user_tables s ON s.relid=c.oid
LEFT JOIN pg_stat_database d ON d.datname=current_database()
ORDER BY w.relation;
COMMIT;
