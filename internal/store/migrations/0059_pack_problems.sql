-- data_objects.pack_problem: why the object is not packed yet, as the executor to pack it last said (issue #53: a
-- 0.3 MB import waited for a 12 GiB reserve and only the agent's log said so), with when; cleared once it is packed.
ALTER TABLE data_objects ADD COLUMN pack_problem TEXT;
ALTER TABLE data_objects ADD COLUMN pack_problem_at TEXT;
