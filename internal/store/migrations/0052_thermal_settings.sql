-- A thermal device setting (thermal.go): while a disk of a host is hot, each GPU of the host Kairo controls gets a
-- lower power limit, above every other owner's setting and belonging to no lease.
ALTER TABLE device_settings DROP CONSTRAINT device_settings_owner_kind_check;
ALTER TABLE device_settings ADD CONSTRAINT device_settings_owner_kind_check CHECK(owner_kind IN('manual','bench','policy','thermal'));
ALTER TABLE device_settings DROP CONSTRAINT device_settings_check;
ALTER TABLE device_settings ADD CONSTRAINT device_settings_check CHECK(owner_kind IN('policy','thermal') OR (owner_kind='manual')=(lease_id IS NULL));
