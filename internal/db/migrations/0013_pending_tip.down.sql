-- Never downgrade an in-progress catch-up and silently lose the work bound.
-- As with all manual downgrades, stop all writers and run in a transaction.
LOCK TABLE chain_state IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM chain_state WHERE pending_work <> '') THEN
        RAISE EXCEPTION 'finish catch-up before dropping pending tip metadata';
    END IF;
END
$$;
ALTER TABLE chain_state
    DROP CONSTRAINT chain_state_pending_tip,
    DROP COLUMN pending_height,
    DROP COLUMN pending_hash,
    DROP COLUMN pending_work;
