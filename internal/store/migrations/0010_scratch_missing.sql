ALTER TABLE attempt_scratch DROP CONSTRAINT attempt_scratch_state_check;
ALTER TABLE attempt_scratch ADD CONSTRAINT attempt_scratch_state_check CHECK(state IN('active','kept','deleted','missing'));
ALTER TABLE attempt_scratch ADD COLUMN missing_at TEXT;

ALTER TABLE store_observations ADD COLUMN scratch_unrecorded_bytes BIGINT NOT NULL DEFAULT 0;
