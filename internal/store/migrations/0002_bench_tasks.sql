ALTER TABLE bench_runs ADD COLUMN task_scope_id TEXT REFERENCES coordination_scopes(id);
CREATE UNIQUE INDEX bench_runs_task_idx ON bench_runs(task_scope_id) WHERE task_scope_id IS NOT NULL;
ALTER TABLE bench_runs DROP CONSTRAINT bench_runs_state_check;
ALTER TABLE bench_runs ADD CONSTRAINT bench_runs_state_check CHECK(state IN('waiting','running','finished','partial','invalid','failed'));
UPDATE bench_runs SET state='partial' WHERE state='invalid' AND references_json IS NOT NULL
 AND EXISTS(SELECT 1 FROM jsonb_each(CASE WHEN jsonb_typeof(references_json::jsonb)='object' THEN references_json::jsonb ELSE '{}'::jsonb END) r WHERE r.value->>'valid'='true');
