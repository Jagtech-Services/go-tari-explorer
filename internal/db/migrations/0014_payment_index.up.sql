-- A NULL count marks pre-upgrade or unsupported history. Never infer an
-- empty input set from an old outputs-only row. Backfill from archive bodies.
ALTER TABLE blocks ADD COLUMN payment_input_count integer CHECK (payment_input_count >= 0);
CREATE INDEX blocks_payment_gaps ON blocks (height) WHERE payment_input_count IS NULL;

ALTER TABLE outputs
    ADD COLUMN output_hash bytea,
    ADD COLUMN payment_reference bytea,
    ADD COLUMN minimum_value_promise numeric(20,0),
    ADD CONSTRAINT output_payment_fields CHECK (
        (output_hash IS NULL AND payment_reference IS NULL AND minimum_value_promise IS NULL)
        OR (output_hash IS NOT NULL AND octet_length(output_hash)=32
            AND payment_reference IS NOT NULL AND octet_length(payment_reference)=32
            AND minimum_value_promise IS NOT NULL AND minimum_value_promise BETWEEN 0 AND 18446744073709551615)
    );
CREATE INDEX outputs_payment_reference ON outputs (payment_reference) WHERE payment_reference IS NOT NULL;

-- A spend belongs to its consuming block, never to the lifetime of the
-- creating row. Suffix removal therefore reverses spends even for outputs
-- created far below the fork. A partial index may lack a creating block.
CREATE TABLE output_spends (
    block_height bigint NOT NULL REFERENCES blocks(height) ON DELETE CASCADE,
    input_index integer NOT NULL CHECK (input_index >= 0),
    output_hash bytea NOT NULL CHECK (octet_length(output_hash)=32),
    PRIMARY KEY (block_height,input_index)
);
CREATE INDEX output_spends_by_hash ON output_spends (output_hash,block_height);
