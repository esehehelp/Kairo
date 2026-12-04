CREATE TABLE run_outputs(
 run_id TEXT NOT NULL,
 store_id TEXT NOT NULL,
 executor_id TEXT NOT NULL,
 root TEXT NOT NULL,
 path TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN('active','missing')),
 last_attempt_id TEXT NOT NULL REFERENCES attempts(id),
 bytes BIGINT,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 missing_at TEXT,
 PRIMARY KEY(run_id,store_id)
);
CREATE INDEX run_outputs_store_idx ON run_outputs(store_id,state);
ALTER TABLE store_observations ADD COLUMN output_bytes BIGINT NOT NULL DEFAULT 0;
