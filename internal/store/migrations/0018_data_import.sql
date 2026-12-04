ALTER TABLE data_objects DROP CONSTRAINT data_objects_kind_check;
ALTER TABLE data_objects ADD CONSTRAINT data_objects_kind_check CHECK(kind IN('output','scratch','import'));
ALTER TABLE data_objects ADD COLUMN name TEXT;
ALTER TABLE data_objects ADD COLUMN delete_source BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX data_objects_name_idx ON data_objects(project_scope_id,name);
ALTER TABLE execution_requests ADD COLUMN inputs_json TEXT;
ALTER TABLE execution_requests ADD COLUMN confine BOOLEAN NOT NULL DEFAULT FALSE;
