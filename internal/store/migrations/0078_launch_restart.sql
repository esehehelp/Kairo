ALTER TABLE orchestration_decisions DROP CONSTRAINT orchestration_decisions_reason_check;
ALTER TABLE orchestration_decisions ADD CONSTRAINT orchestration_decisions_reason_check
 CHECK(reason IN('initial','continuation','quarantine_restart','gang_restart','rerun','loss_continuation','persistent_restart','failure_continuation','launch_restart'));
