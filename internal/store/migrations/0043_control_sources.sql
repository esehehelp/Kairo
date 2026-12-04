CREATE TABLE control_source_runs(
 execution_id TEXT NOT NULL REFERENCES execution_requests(id),
 source_id TEXT NOT NULL REFERENCES source_snapshots(id),
 PRIMARY KEY(execution_id, source_id)
);
CREATE INDEX control_source_runs_source_idx ON control_source_runs(source_id);
