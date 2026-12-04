CREATE TABLE attempt_streams(
 attempt_id TEXT NOT NULL REFERENCES attempts(id),
 stream TEXT NOT NULL,
 status_json TEXT NOT NULL,
 observed_at TEXT NOT NULL,
 PRIMARY KEY(attempt_id, stream)
);
