-- Older publishers omit singleton on INSERT ... ON CONFLICT. Without a
-- default, their proposed row fails the primary key's NOT NULL check before
-- the conflict update. Their preceding child replacements roll back with it.
-- Existing checkpoints and explicit writes are unaffected.
ALTER TABLE chain_state ALTER COLUMN singleton DROP DEFAULT;
