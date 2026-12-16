ALTER TABLE output_landings ADD COLUMN failed_nodes JSONB NOT NULL DEFAULT '{}';
ALTER TABLE output_landings ADD COLUMN bringing_at TEXT;
