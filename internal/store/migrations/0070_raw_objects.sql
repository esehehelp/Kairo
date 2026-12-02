ALTER TABLE data_objects ADD COLUMN list_wanted_at TEXT;
CREATE TABLE object_reads(
 token_hash TEXT PRIMARY KEY,
 object_id TEXT NOT NULL REFERENCES data_objects(id),
 path TEXT NOT NULL,
 node_id TEXT NOT NULL,
 store_id TEXT NOT NULL,
 root TEXT NOT NULL,
 reader_executor_id TEXT NOT NULL,
 created_at TEXT NOT NULL,
 expires_at TEXT NOT NULL
);
CREATE INDEX object_reads_expires_idx ON object_reads(expires_at);
