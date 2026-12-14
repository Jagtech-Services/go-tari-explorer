-- Work belongs to a specific observed head. A page below it may be
-- published, but the head cannot be used to certify that smaller page.
ALTER TABLE chain_state
    ADD COLUMN pending_height bigint NOT NULL DEFAULT 0,
    ADD COLUMN pending_hash text NOT NULL DEFAULT '',
    ADD COLUMN pending_work text NOT NULL DEFAULT '',
    ADD CONSTRAINT chain_state_pending_tip CHECK (
        (pending_height = 0 AND pending_hash = '' AND pending_work = '')
        OR (tip_height IS NOT NULL AND pending_height > tip_height
            AND accumulated_work = '' AND verified_at IS NULL
            AND pending_hash ~ '^[0-9a-f]{64}$'
            AND pending_work ~ '^([0-9a-f]{2}){1,64}$'
            AND pending_work !~ '^0+$')
    );
