ALTER TABLE attempt_usage ADD COLUMN ram_peak_bytes BIGINT;
ALTER TABLE attempt_usage ADD COLUMN cpu_peak_millis BIGINT;
ALTER TABLE attempt_usage ADD COLUMN cpu_time_ms BIGINT;
ALTER TABLE attempt_usage ADD COLUMN cpu_covered_ms BIGINT;
UPDATE attempt_usage SET ram_peak_bytes = ram_bytes, cpu_peak_millis = cpu_millis;
