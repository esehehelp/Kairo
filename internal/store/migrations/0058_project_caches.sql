-- project_caches: each project's cache directory on a volatile store, <root>/cache/<project scope id>, as its executor
-- reports it (issue #54 (c), caches.go): its bytes, when it was first found, and whether it is being evicted (evicting)
-- or was kept lately instead (kept_at). Kairo removes one only while no lease of its project is live on the node: when
-- the store is short of room (least recently used first) and, whatever the room, one unused for 14 days.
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
