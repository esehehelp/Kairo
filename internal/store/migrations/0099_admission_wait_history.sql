CREATE TABLE admission_wait_history(
 id BIGSERIAL PRIMARY KEY,
 execution_id TEXT NOT NULL,
 reason_code TEXT NOT NULL,
 node_id TEXT,
 detail TEXT NOT NULL DEFAULT '',
 started_at TIMESTAMPTZ NOT NULL,
 ended_at TIMESTAMPTZ
);
CREATE UNIQUE INDEX admission_wait_history_open_idx ON admission_wait_history(execution_id) WHERE ended_at IS NULL;
CREATE INDEX admission_wait_history_started_idx ON admission_wait_history(started_at);
CREATE INDEX admission_wait_history_ended_idx ON admission_wait_history(ended_at);
INSERT INTO admission_wait_history(execution_id,reason_code,node_id,detail,started_at)
 SELECT execution_id,reason_code,node_id,left(COALESCE((detail_json::jsonb)->>'message',''),240),since::timestamptz FROM admission_waits;
