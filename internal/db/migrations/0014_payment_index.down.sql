-- Only roll back unused schema. Restore a verified pre-upgrade copy
-- instead of silently discarding indexed search data.
LOCK TABLE blocks, outputs, output_spends IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM blocks WHERE payment_input_count IS NOT NULL)
       OR EXISTS (SELECT FROM outputs WHERE payment_reference IS NOT NULL)
       OR EXISTS (SELECT FROM output_spends) THEN
        RAISE EXCEPTION 'payment index populated, restore the pre-upgrade backup';
    END IF;
END $$;
DROP TABLE output_spends;
ALTER TABLE outputs DROP COLUMN output_hash, DROP COLUMN payment_reference, DROP COLUMN minimum_value_promise;
ALTER TABLE blocks DROP COLUMN payment_input_count;
