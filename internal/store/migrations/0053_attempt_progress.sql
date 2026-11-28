-- The progress each attempt reported over its run (progress.go), not only its latest (attempts.progress_json): one
-- row per heartbeat at most every 30 s, and every change of unit or total, kept for good (a run's speed over time,
-- on each device, is what planning learns from).
CREATE TABLE attempt_progress(
 attempt_id TEXT NOT NULL REFERENCES attempts(id),
 observed_at TIMESTAMPTZ NOT NULL,
 unit TEXT,
 current DOUBLE PRECISION,
 total DOUBLE PRECISION,
 message TEXT,
 progress_json TEXT NOT NULL,
 PRIMARY KEY(attempt_id,observed_at)
);
CREATE INDEX attempt_progress_observed_idx ON attempt_progress(observed_at);
