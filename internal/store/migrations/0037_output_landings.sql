CREATE TABLE output_landings(
 execution_id TEXT PRIMARY KEY REFERENCES execution_requests(id),
 run_id TEXT NOT NULL,
 reason TEXT NOT NULL CHECK(reason IN('move','checkpoint')),
 from_run_id TEXT NOT NULL,
 from_store_id TEXT,
 object_id TEXT REFERENCES data_objects(id),
 node_id TEXT NOT NULL,
 store_id TEXT,
 executor_id TEXT,
 state TEXT NOT NULL CHECK(state IN('waiting','packing','bringing','placed','done','failed')),
 bytes BIGINT,
 estimate_json TEXT,
 problem TEXT,
 token_hash TEXT,
 token_expires_at TEXT,
 source_store_id TEXT,
 source_root TEXT,
 source_month TEXT,
 source_node_id TEXT,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
CREATE INDEX output_landings_run_idx ON output_landings(run_id,state);
CREATE INDEX output_landings_object_idx ON output_landings(object_id);
ALTER TABLE data_objects DROP CONSTRAINT data_objects_kind_check;
ALTER TABLE data_objects ADD CONSTRAINT data_objects_kind_check CHECK(kind IN('output','scratch','import','run-snapshot','output-move'));
ALTER TABLE run_outputs ALTER COLUMN last_attempt_id DROP NOT NULL;
ALTER TABLE run_outputs DROP CONSTRAINT run_outputs_state_check;
ALTER TABLE run_outputs ADD CONSTRAINT run_outputs_state_check CHECK(state IN('active','missing','deleted','moved'));
