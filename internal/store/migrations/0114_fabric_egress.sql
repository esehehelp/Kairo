ALTER TABLE fabric_service_addresses DROP CONSTRAINT fabric_service_addresses_kind_check;
ALTER TABLE fabric_service_addresses ADD CONSTRAINT fabric_service_addresses_kind_check CHECK(kind IN ('host','attempt','egress'));
ALTER TABLE fabric_nodes ADD COLUMN egress BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE fabric_nodes ADD COLUMN egress_ready BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE fabric_nodes ADD COLUMN egress_problem TEXT;
ALTER TABLE fabric_nodes ADD COLUMN egress_reported_at TEXT;
