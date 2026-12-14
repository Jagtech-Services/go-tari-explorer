-- Manual downgrade only, inside a transaction after a backup. Refuse overflow.
ALTER TABLE blocks
    ALTER difficulty TYPE bigint,
    ALTER adjusted_difficulty TYPE bigint,
    ALTER achieved_difficulty TYPE bigint,
    ALTER reward_micro_minotari TYPE bigint;
ALTER TABLE difficulty_snapshots
    ALTER difficulty TYPE bigint,
    ALTER adjusted_difficulty TYPE bigint;
ALTER TABLE template_difficulty_snapshots
    ALTER target_difficulty TYPE bigint,
    ALTER reward TYPE bigint,
    DROP COLUMN parent_hash;
DROP INDEX idx_blocks_algo_latest, idx_difficulty_height, idx_template_height;
DROP TABLE chain_state;
