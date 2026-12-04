ALTER TABLE commands DROP CONSTRAINT commands_origin_check;
ALTER TABLE commands ADD CONSTRAINT commands_origin_check
 CHECK(origin IN('scope_pause','priority_preemption','node_quarantine','operator_checkpoint','data_protection','owner_use','memory_pressure','worker'));
ALTER TABLE commands DROP CONSTRAINT commands_kind_origin_check;
ALTER TABLE commands ADD CONSTRAINT commands_kind_origin_check
 CHECK((kind='checkpoint') = (origin IN('operator_checkpoint','data_protection','worker')));
ALTER TABLE execution_requests ADD COLUMN stream_snapshot_id TEXT REFERENCES source_snapshots(id);
