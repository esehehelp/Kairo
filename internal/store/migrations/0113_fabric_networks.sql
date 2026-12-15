ALTER TABLE fabric_segments DROP CONSTRAINT fabric_segments_purpose_check;
ALTER TABLE fabric_segments ADD CONSTRAINT fabric_segments_purpose_check CHECK(purpose IN ('manual','gang','service','network'));
ALTER TABLE fabric_segments ADD COLUMN name TEXT NOT NULL DEFAULT '';
ALTER TABLE fabric_segments ADD COLUMN hosts_only BOOLEAN NOT NULL DEFAULT FALSE;
CREATE UNIQUE INDEX fabric_segments_network_name ON fabric_segments(name) WHERE purpose='network';
