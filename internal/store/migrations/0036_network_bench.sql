ALTER TABLE bench_runs ALTER COLUMN execution_id DROP NOT NULL;
ALTER TABLE bench_runs ADD COLUMN net_token TEXT;
