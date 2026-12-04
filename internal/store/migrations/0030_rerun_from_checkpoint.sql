ALTER TABLE orchestration_task_reruns ADD COLUMN checkpoint_command_id TEXT;
ALTER TABLE orchestration_task_reruns ADD COLUMN continuation_ref TEXT;
ALTER TABLE orchestration_decisions DROP CONSTRAINT orchestration_decisions_reason_check;
ALTER TABLE orchestration_decisions ADD CONSTRAINT orchestration_decisions_reason_check
 CHECK(reason IN('initial','continuation','quarantine_restart','gang_restart','rerun','loss_continuation'));
