ALTER TABLE orchestration_tasks ADD COLUMN name_shared BOOLEAN NOT NULL DEFAULT FALSE;
UPDATE orchestration_tasks t SET name_shared=TRUE FROM (SELECT task_scope_id,row_number() OVER (PARTITION BY name ORDER BY created_at,task_scope_id) AS n FROM orchestration_tasks) o
WHERE o.task_scope_id=t.task_scope_id AND o.n>1;
CREATE UNIQUE INDEX orchestration_tasks_name_unique ON orchestration_tasks(name) WHERE NOT name_shared;
