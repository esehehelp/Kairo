CREATE TABLE raw_reads(
 token_hash TEXT PRIMARY KEY,
 sha256 TEXT NOT NULL,
 node_id TEXT NOT NULL,
 store_id TEXT NOT NULL,
 root TEXT NOT NULL,
 reader_executor_id TEXT NOT NULL,
 created_at TEXT NOT NULL,
 expires_at TEXT NOT NULL
);
CREATE INDEX raw_reads_expires ON raw_reads(expires_at);
