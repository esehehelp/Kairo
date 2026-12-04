CREATE TABLE control_dumps(
 execution_id TEXT PRIMARY KEY REFERENCES execution_requests(id),
 kind TEXT NOT NULL CHECK(kind IN('base','delta')),
 base_execution_id TEXT REFERENCES execution_requests(id),
 sha256 TEXT NOT NULL,
 bytes BIGINT NOT NULL,
 new_bytes BIGINT NOT NULL DEFAULT 0,
 chunks BYTEA,
 created_at TEXT NOT NULL,
 CHECK((kind='base') = (chunks IS NOT NULL AND base_execution_id IS NULL))
);
CREATE INDEX control_dumps_base_idx ON control_dumps(base_execution_id);
