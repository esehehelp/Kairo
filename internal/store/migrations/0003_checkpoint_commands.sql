ALTER TABLE commands DROP CONSTRAINT commands_kind_check;
ALTER TABLE commands ADD CONSTRAINT commands_kind_check CHECK(kind IN('suspend','checkpoint'));
ALTER TABLE commands DROP CONSTRAINT commands_origin_check;
ALTER TABLE commands ADD CONSTRAINT commands_origin_check
 CHECK(origin IN('scope_pause','priority_preemption','node_quarantine','operator_checkpoint'));
ALTER TABLE commands ADD CONSTRAINT commands_kind_origin_check
 CHECK((kind='checkpoint') = (origin='operator_checkpoint'));
DROP INDEX one_live_suspend_per_attempt;
CREATE UNIQUE INDEX one_live_suspend_per_attempt ON commands(attempt_id)
 WHERE kind='suspend' AND state IN('pending','accepted','checkpointing','checkpointed');
CREATE UNIQUE INDEX one_live_checkpoint_per_attempt ON commands(attempt_id)
 WHERE kind='checkpoint' AND state IN('pending','accepted','checkpointing');
