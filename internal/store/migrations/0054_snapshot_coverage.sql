-- Run snapshots their run's output covers (snapshot_coverage.go): when a snapshot was checked against its run's
-- output (every file of it in the output: dropped).
ALTER TABLE data_objects ADD COLUMN coverage_checked_at TEXT;
