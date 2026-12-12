CREATE INDEX orchestration_tasks_checkpoint_keep ON orchestration_tasks(task_scope_id) WHERE COALESCE((execution_template_json::jsonb->>'checkpoint_keep_last')::int,0)>0;
