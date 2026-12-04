CREATE TABLE data_objects(
 id TEXT PRIMARY KEY,
 kind TEXT NOT NULL CHECK(kind IN('output','scratch')),
 source_id TEXT NOT NULL,
 store_id TEXT NOT NULL,
 executor_id TEXT NOT NULL,
 root TEXT NOT NULL,
 source_path TEXT NOT NULL,
 project_scope_id TEXT,
 state TEXT NOT NULL CHECK(state IN('packing','packed')),
 pack_path TEXT,
 manifest_path TEXT,
 content_bytes BIGINT,
 files BIGINT,
 skipped BIGINT,
 pack_bytes BIGINT,
 pack_sha256 TEXT,
 manifest_sha256 TEXT,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 packed_at TEXT,
 UNIQUE(kind,source_id,store_id)
);
CREATE INDEX data_objects_executor_idx ON data_objects(executor_id,state);
CREATE INDEX data_objects_store_idx ON data_objects(store_id,state);
