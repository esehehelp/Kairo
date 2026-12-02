CREATE FUNCTION pg_temp.unplace_exclusive(x jsonb) RETURNS jsonb LANGUAGE sql AS $$
  SELECT CASE WHEN jsonb_typeof(x)='array' THEN COALESCE((SELECT jsonb_agg(r - 'device') FROM jsonb_array_elements(x) r), '[]'::jsonb) ELSE x END
$$;
CREATE FUNCTION pg_temp.unplace_capacity(c jsonb) RETURNS jsonb LANGUAGE sql AS $$
  SELECT CASE WHEN jsonb_typeof(c->'disks')='array' THEN jsonb_set(c, '{disks}', COALESCE((SELECT jsonb_agg(d - 'filesystem') FROM jsonb_array_elements(c->'disks') d), '[]'::jsonb)) ELSE c END
$$;
CREATE FUNCTION pg_temp.unplace(e jsonb) RETURNS jsonb LANGUAGE sql AS $$
  SELECT (e - 'store')
    || jsonb_build_object('executor', jsonb_build_object('labels', '{}'::jsonb))
    || CASE WHEN jsonb_typeof(e->'exclusive')='array' THEN jsonb_build_object('exclusive', pg_temp.unplace_exclusive(e->'exclusive')) ELSE '{}'::jsonb END
    || CASE WHEN jsonb_typeof(e->'capacity')='object' THEN jsonb_build_object('capacity', pg_temp.unplace_capacity(e->'capacity')) ELSE '{}'::jsonb END
    || CASE WHEN jsonb_typeof(e->'gang')='object' AND jsonb_typeof(e->'gang'->'ranks')='array' THEN jsonb_build_object('gang', jsonb_set(e->'gang', '{ranks}', COALESCE((SELECT jsonb_agg((r - 'executor')
        || CASE WHEN jsonb_typeof(r->'exclusive')='array' THEN jsonb_build_object('exclusive', pg_temp.unplace_exclusive(r->'exclusive')) ELSE '{}'::jsonb END
        || CASE WHEN jsonb_typeof(r->'capacity')='object' THEN jsonb_build_object('capacity', pg_temp.unplace_capacity(r->'capacity')) ELSE '{}'::jsonb END)
      FROM jsonb_array_elements(e->'gang'->'ranks') r), '[]'::jsonb))) ELSE '{}'::jsonb END
$$;

CREATE TEMP TABLE unplaced_tasks ON COMMIT DROP AS
SELECT t.task_scope_id, t.execution_template_json::jsonb AS declared
FROM orchestration_tasks t JOIN coordination_scopes p ON p.id=t.project_scope_id
WHERE p.external_key<>'kairo'
  AND NOT EXISTS(SELECT 1 FROM execution_requests e WHERE e.task_scope_id=t.task_scope_id AND e.state='started')
  AND pg_temp.unplace(t.execution_template_json::jsonb)<>t.execution_template_json::jsonb;

UPDATE execution_requests e SET executor_selector_json=((e.executor_selector_json::jsonb
    - CASE WHEN COALESCE(u.declared->'executor'->>'node','')<>'' AND e.executor_selector_json::jsonb->>'node'=u.declared->'executor'->>'node' THEN 'node' ELSE '' END)
    || CASE WHEN jsonb_typeof(u.declared->'executor'->'labels')='object' AND u.declared->'executor'->'labels'<>'{}'::jsonb THEN jsonb_build_object('labels', '{}'::jsonb) ELSE '{}'::jsonb END)::text
FROM unplaced_tasks u WHERE e.task_scope_id=u.task_scope_id AND e.state='waiting';

UPDATE execution_requests e SET store_id=NULL
FROM unplaced_tasks u WHERE e.task_scope_id=u.task_scope_id AND e.state='waiting' AND e.store_id=u.declared->>'store';

UPDATE resource_requests r SET constraints_json=(r.constraints_json::jsonb - 'device')::text
FROM execution_requests e JOIN unplaced_tasks u ON u.task_scope_id=e.task_scope_id
WHERE r.execution_id=e.id AND e.state='waiting' AND r.kind='gpu'
  AND r.constraints_json::jsonb->>'device' IN (SELECT x->>'device' FROM jsonb_array_elements(CASE WHEN jsonb_typeof(u.declared->'exclusive')='array' THEN u.declared->'exclusive' ELSE '[]'::jsonb END) x);

UPDATE resource_requests r SET filesystem=''
FROM execution_requests e JOIN unplaced_tasks u ON u.task_scope_id=e.task_scope_id
WHERE r.execution_id=e.id AND e.state='waiting' AND r.kind='disk'
  AND r.filesystem IN (SELECT d->>'filesystem' FROM jsonb_array_elements(CASE WHEN jsonb_typeof(u.declared->'capacity'->'disks')='array' THEN u.declared->'capacity'->'disks' ELSE '[]'::jsonb END) d);

UPDATE orchestration_tasks t SET execution_template_json=pg_temp.unplace(u.declared)::text
FROM unplaced_tasks u WHERE t.task_scope_id=u.task_scope_id;

DROP FUNCTION pg_temp.unplace(jsonb);
DROP FUNCTION pg_temp.unplace_capacity(jsonb);
DROP FUNCTION pg_temp.unplace_exclusive(jsonb);
