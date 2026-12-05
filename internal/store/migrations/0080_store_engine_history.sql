CREATE TABLE store_engine_history(
 store_id TEXT NOT NULL,
 sampled_at TIMESTAMPTZ NOT NULL,
 engine_bytes BIGINT NOT NULL,
 PRIMARY KEY(store_id,sampled_at)
);
CREATE INDEX store_engine_history_sampled_idx ON store_engine_history(sampled_at);
