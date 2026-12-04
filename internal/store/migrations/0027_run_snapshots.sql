ALTER TABLE data_objects DROP CONSTRAINT data_objects_kind_check;
ALTER TABLE data_objects ADD CONSTRAINT data_objects_kind_check CHECK(kind IN('output','scratch','import','run-snapshot'));
ALTER TABLE data_objects ADD COLUMN snapshot_since TEXT;
