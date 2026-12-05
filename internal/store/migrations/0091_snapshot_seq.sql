CREATE FUNCTION snapshot_run(source_id TEXT) RETURNS TEXT LANGUAGE sql IMMUTABLE PARALLEL SAFE RETURN split_part(source_id,'~',1);
CREATE FUNCTION snapshot_seq(source_id TEXT) RETURNS BIGINT LANGUAGE sql IMMUTABLE PARALLEL SAFE RETURN CASE WHEN source_id ~ '~[0-9]+$' THEN split_part(source_id,'~',2)::bigint END;
CREATE INDEX data_objects_snapshot_seq_idx ON data_objects(snapshot_run(source_id),store_id,snapshot_seq(source_id)) WHERE kind='run-snapshot';
