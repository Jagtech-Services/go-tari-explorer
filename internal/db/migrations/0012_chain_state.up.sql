-- One database tracks one contiguous verified interval for one genesis.
-- A legacy index has no provenance. Preserve its rows but require shadow replay.
CREATE TABLE chain_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    genesis_hash text NOT NULL DEFAULT '',
    start_height bigint,
    tip_height bigint REFERENCES blocks(height) DEFERRABLE INITIALLY DEFERRED,
    tip_hash text NOT NULL DEFAULT '',
    accumulated_work text NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 0,
    quarantine_reason text NOT NULL DEFAULT '',
    verified_at timestamptz,
    CHECK ((tip_height IS NULL AND start_height IS NULL) OR
           (tip_height IS NOT NULL AND start_height IS NOT NULL AND tip_height >= start_height
            AND start_height >= 0 AND genesis_hash <> '' AND tip_hash <> ''))
);
INSERT INTO chain_state(quarantine_reason)
SELECT 'Unverified pre-checkpoint history. Rebuild in a fresh database.'
WHERE EXISTS (SELECT 1 FROM blocks);

ALTER TABLE blocks
    ALTER difficulty TYPE numeric(20,0),
    ALTER adjusted_difficulty TYPE numeric(20,0),
    ALTER achieved_difficulty TYPE numeric(20,0),
    ALTER reward_micro_minotari TYPE numeric(20,0);
ALTER TABLE difficulty_snapshots
    ALTER difficulty TYPE numeric(20,0),
    ALTER adjusted_difficulty TYPE numeric(20,0);
ALTER TABLE template_difficulty_snapshots
    ADD COLUMN parent_hash text NOT NULL DEFAULT '',
    ALTER target_difficulty TYPE numeric(20,0),
    ALTER reward TYPE numeric(20,0);

CREATE INDEX idx_blocks_algo_latest ON blocks (pow_algo, height DESC);
CREATE INDEX idx_template_parent ON template_difficulty_snapshots (parent_hash, height);
CREATE INDEX idx_difficulty_height ON difficulty_snapshots (height);
CREATE INDEX idx_template_height ON template_difficulty_snapshots (height);
