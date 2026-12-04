ALTER TABLE commands ADD COLUMN dropped_at TEXT;
ALTER TABLE commands ADD COLUMN drop_reason TEXT;
ALTER TABLE data_objects ADD COLUMN supersession_checked_at TEXT;
CREATE TABLE checkpoint_removals(
 command_id TEXT NOT NULL REFERENCES commands(id),
 run_id TEXT NOT NULL,
 store_id TEXT NOT NULL,
 executor_id TEXT NOT NULL REFERENCES executors(id),
 path TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN('removing','removed','kept')),
 claimed_at TEXT,
 bytes BIGINT,
 problem TEXT,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 PRIMARY KEY(command_id,run_id,store_id)
);
CREATE INDEX checkpoint_removals_executor_idx ON checkpoint_removals(executor_id,state);
CREATE INDEX checkpoint_removals_run_idx ON checkpoint_removals(run_id,state);
