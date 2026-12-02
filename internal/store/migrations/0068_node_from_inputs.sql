ALTER TABLE execution_requests ADD COLUMN node_from_inputs BOOLEAN NOT NULL DEFAULT false;
UPDATE execution_requests e SET node_from_inputs=true
FROM orchestration_task_executions te JOIN orchestration_tasks t ON t.task_scope_id=te.task_scope_id
WHERE te.execution_id=e.id AND te.reason='initial' AND e.state='waiting' AND e.inputs_json IS NOT NULL AND e.store_id IS NULL
AND COALESCE(e.executor_selector_json::jsonb->>'node','')<>''
AND COALESCE(t.execution_template_json::jsonb->'executor'->>'node','')=''
AND NOT EXISTS(SELECT 1 FROM gang_members gm WHERE gm.execution_id=e.id);
