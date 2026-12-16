ALTER TABLE store_observations ADD COLUMN packs_unrecorded INTEGER NOT NULL DEFAULT 0;
ALTER TABLE store_observations ADD COLUMN pack_unrecorded_bytes BIGINT NOT NULL DEFAULT 0;
