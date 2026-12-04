CREATE TABLE project_caches(
 store_id TEXT NOT NULL,
 project_scope_id TEXT NOT NULL,
 root TEXT NOT NULL,
 executor_id TEXT NOT NULL,
 bytes BIGINT NOT NULL DEFAULT 0,
 state TEXT NOT NULL CHECK(state IN('present','evicting')),
 first_seen_at TEXT NOT NULL,
 measured_at TEXT NOT NULL,
 kept_at TEXT,
 PRIMARY KEY(store_id,project_scope_id)
);
