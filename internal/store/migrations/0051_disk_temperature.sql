-- Temperatures in the hardware history (a disk's, from the filesystem provider, and a GPU's), and a disk found hot
-- (thermal.go): since when its temperature has been at or over [thermal] disk_hot_c, until it falls under
-- disk_cool_c.
ALTER TABLE resource_history ADD COLUMN temperature_c DOUBLE PRECISION;
ALTER TABLE resource_instances ADD COLUMN hot_since TEXT;
