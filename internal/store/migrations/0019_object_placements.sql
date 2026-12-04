CREATE TABLE object_placements(
 object_id TEXT NOT NULL REFERENCES data_objects(id),
 store_id TEXT NOT NULL,
 executor_id TEXT NOT NULL,
 root TEXT NOT NULL,
 path TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN('fetching','ready')),
 bytes BIGINT,
 source_store_id TEXT,
 source_root TEXT,
 source_month TEXT,
 source_node_id TEXT,
 token_hash TEXT,
 token_expires_at TEXT,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 ready_at TEXT,
 PRIMARY KEY(object_id,store_id)
);
CREATE INDEX object_placements_executor_idx ON object_placements(executor_id,state);
