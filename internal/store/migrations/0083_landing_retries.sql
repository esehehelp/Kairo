ALTER TABLE output_landings ADD COLUMN tries INTEGER NOT NULL DEFAULT 0;
ALTER TABLE output_landings ADD COLUMN retry_at TEXT;
ALTER TABLE output_landings ADD COLUMN problem_at TEXT;
