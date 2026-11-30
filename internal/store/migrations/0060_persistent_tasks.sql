-- No priority (issue #57): Kairo orders waiting work to shorten the sum of the finite tasks' completion times and
-- never suspends running finite work for waiting work. A persistent task (policy Persistent@v1) may be killed and
-- started again at any time: its execution yields what a finite execution needs (yield_terminations) and its task
-- runs again (orchestration reason persistent_restart).
DROP INDEX IF EXISTS executions_admission_idx;
ALTER TABLE execution_requests DROP COLUMN priority;
CREATE INDEX executions_admission_idx ON execution_requests(state,submitted_at);
ALTER TABLE execution_requests ADD COLUMN persistent BOOLEAN NOT NULL DEFAULT FALSE;
-- yield_terminations: a persistent execution's attempt killed (for room a waiting finite execution needs, or by a
-- pause), reason saying which; the executor carries it out as a quarantine termination (its graceful stop, then the
-- kill of its process tree).
CREATE TABLE yield_terminations(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts(id),
 execution_id TEXT NOT NULL REFERENCES execution_requests(id),
 executor_id TEXT NOT NULL,
 node_id TEXT NOT NULL,
 reason TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN('pending','terminated')),
 requested_at TEXT NOT NULL,
 terminated_at TEXT
);
CREATE INDEX yield_terminations_executor_idx ON yield_terminations(executor_id,state);
-- The hardware bench still yields its device to waiting work (origin yield; priority_preemption is history).
ALTER TABLE commands DROP CONSTRAINT commands_origin_check;
ALTER TABLE commands ADD CONSTRAINT commands_origin_check
 CHECK(origin IN('scope_pause','priority_preemption','node_quarantine','operator_checkpoint','data_protection','owner_use','memory_pressure','worker','yield'));
ALTER TABLE orchestration_decisions DROP CONSTRAINT orchestration_decisions_reason_check;
ALTER TABLE orchestration_decisions ADD CONSTRAINT orchestration_decisions_reason_check
 CHECK(reason IN('initial','continuation','quarantine_restart','gang_restart','rerun','loss_continuation','persistent_restart'));
