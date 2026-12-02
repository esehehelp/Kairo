ALTER TABLE fabric_segments DROP CONSTRAINT fabric_segments_purpose_check;
ALTER TABLE fabric_segments ADD CONSTRAINT fabric_segments_purpose_check CHECK(purpose IN ('manual','gang','service'));
CREATE TABLE fabric_service_addresses(
 address TEXT PRIMARY KEY,
 vni INTEGER NOT NULL REFERENCES fabric_segments(vni) ON DELETE CASCADE,
 kind TEXT NOT NULL CHECK(kind IN ('host','attempt')),
 owner TEXT NOT NULL,
 node_id TEXT NOT NULL REFERENCES nodes(id),
 created_at TEXT NOT NULL,
 UNIQUE(vni, kind, owner)
);
