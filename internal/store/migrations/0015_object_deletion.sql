ALTER TABLE data_objects ADD COLUMN source_state TEXT NOT NULL DEFAULT 'present' CHECK(source_state IN('present','deleting','deleted','kept'));
ALTER TABLE data_objects ADD COLUMN source_reason TEXT;
ALTER TABLE data_objects ADD COLUMN source_deleted_at TEXT;
ALTER TABLE run_outputs DROP CONSTRAINT run_outputs_state_check;
ALTER TABLE run_outputs ADD CONSTRAINT run_outputs_state_check CHECK(state IN('active','missing','deleted'));
ALTER TABLE object_copies ADD COLUMN checked_at TEXT;
ALTER TABLE object_copies ADD COLUMN check_problem TEXT;
CREATE TABLE node_trims(
 node_id TEXT PRIMARY KEY,
 requested_at TEXT,
 requested_bytes BIGINT NOT NULL DEFAULT 0,
 ordered_at TEXT,
 trimmed_at TEXT,
 failed_at TEXT,
 problem TEXT,
 output TEXT,
 updated_at TEXT NOT NULL
);
