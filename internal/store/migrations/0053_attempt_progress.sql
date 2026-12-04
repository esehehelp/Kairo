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
