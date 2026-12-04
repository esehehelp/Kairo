CREATE TABLE resource_history(
 resource_id TEXT NOT NULL,
 sampled_at TIMESTAMPTZ NOT NULL,
 total_bytes BIGINT,
 free_bytes BIGINT,
 utilization DOUBLE PRECISION,
 reserved BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(resource_id,sampled_at)
);
CREATE INDEX resource_history_sampled_idx ON resource_history(sampled_at);
CREATE TABLE device_history(
 device TEXT NOT NULL,
 sampled_at TIMESTAMPTZ NOT NULL,
 power_w DOUBLE PRECISION,
 power_limit_w DOUBLE PRECISION,
 sm_clock_mhz DOUBLE PRECISION,
 mem_util DOUBLE PRECISION,
 PRIMARY KEY(device,sampled_at)
);
CREATE INDEX device_history_sampled_idx ON device_history(sampled_at);
