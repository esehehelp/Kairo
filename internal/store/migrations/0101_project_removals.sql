CREATE TABLE project_removals(
 project_scope_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 actor TEXT,
 requested_at TEXT NOT NULL
);
