-- Only on a stopped copy with the matching old binaries. This re-enables
-- implicit checkpoint writes. Keep all incompatible writers disconnected.
ALTER TABLE chain_state ALTER COLUMN singleton SET DEFAULT true;
