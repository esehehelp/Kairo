CREATE TABLE placement_parts(
 object_id TEXT NOT NULL,
 store_id TEXT NOT NULL,
 part_id TEXT NOT NULL,
 token_hash TEXT NOT NULL,
 token_expires_at TEXT NOT NULL,
 source_store_id TEXT NOT NULL,
 source_root TEXT NOT NULL,
 source_month TEXT,
 source_node_id TEXT NOT NULL,
 PRIMARY KEY(object_id,store_id,part_id)
);
CREATE INDEX placement_parts_token_idx ON placement_parts(token_hash);
