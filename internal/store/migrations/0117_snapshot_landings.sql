ALTER TABLE executors ADD COLUMN snapshot_landings BOOLEAN NOT NULL DEFAULT false;
CREATE TABLE landing_parts(
 execution_id TEXT NOT NULL,
 part_id TEXT NOT NULL,
 token_hash TEXT NOT NULL,
 token_expires_at TEXT NOT NULL,
 source_store_id TEXT NOT NULL,
 source_root TEXT NOT NULL,
 source_month TEXT,
 source_node_id TEXT NOT NULL,
 PRIMARY KEY(execution_id,part_id)
);
CREATE INDEX landing_parts_token_idx ON landing_parts(token_hash);
