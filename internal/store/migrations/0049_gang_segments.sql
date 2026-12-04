ALTER TABLE fabric_segments DROP CONSTRAINT fabric_segments_purpose_check;
ALTER TABLE fabric_segments ADD CONSTRAINT fabric_segments_purpose_check CHECK(purpose IN ('manual','gang'));
CREATE SEQUENCE fabric_gang_vni START 100000 MAXVALUE 16777215;
ALTER TABLE gang_placements ADD COLUMN vni INTEGER;
ALTER TABLE gang_placements ADD COLUMN subnet TEXT NOT NULL DEFAULT '';
ALTER TABLE gang_placements ADD COLUMN mtu INTEGER NOT NULL DEFAULT 0;
ALTER TABLE gang_placement_leases ADD COLUMN address TEXT NOT NULL DEFAULT '';
