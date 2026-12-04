ALTER TABLE execution_requests ADD COLUMN streams_json TEXT;
ALTER TABLE execution_requests ADD COLUMN input_checkpoint_command_id TEXT;
CREATE TABLE raw_identities(
 url TEXT PRIMARY KEY,
 size BIGINT NOT NULL,
 sha256 TEXT NOT NULL,
 chunk_bytes BIGINT NOT NULL,
 chunks_json TEXT NOT NULL,
 identified_at TEXT NOT NULL,
 attempt_id TEXT
);
CREATE TABLE raw_placements(
 store_id TEXT NOT NULL,
 root TEXT NOT NULL,
 sha256 TEXT NOT NULL,
 executor_id TEXT NOT NULL,
 bytes BIGINT NOT NULL,
 state TEXT NOT NULL CHECK(state IN('ready','evicting')),
 created_at TEXT NOT NULL,
 last_used_at TEXT NOT NULL,
 PRIMARY KEY(store_id,sha256)
);
CREATE TABLE raw_records(
 sha256 TEXT NOT NULL,
 framing TEXT NOT NULL,
 records BIGINT NOT NULL,
 learned_at TEXT NOT NULL,
 PRIMARY KEY(sha256, framing)
);
