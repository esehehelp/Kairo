CREATE TABLE source_snapshots(
 id TEXT PRIMARY KEY,
 pack_bytes BIGINT NOT NULL, pack_sha256 TEXT NOT NULL,
 list_sha256 TEXT NOT NULL, list TEXT NOT NULL,
 files BIGINT NOT NULL, content_bytes BIGINT NOT NULL, skipped BIGINT NOT NULL DEFAULT 0,
 project TEXT, source_name TEXT,
 origin_host TEXT, origin_root TEXT, git_head TEXT, git_dirty BOOLEAN,
 created_by TEXT, created_at TEXT NOT NULL
);
ALTER TABLE orchestration_tasks ADD COLUMN source_snapshot_id TEXT REFERENCES source_snapshots(id);
ALTER TABLE execution_requests ADD COLUMN source_snapshot_id TEXT REFERENCES source_snapshots(id);
