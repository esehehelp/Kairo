CREATE TABLE project_spec_files(
 project_scope_id TEXT NOT NULL REFERENCES coordination_scopes(id),
 role TEXT NOT NULL CHECK(role IN('project','task','spec')),
 host TEXT NOT NULL,
 path TEXT NOT NULL,
 path_key TEXT NOT NULL,
 registered_at TEXT NOT NULL,
 PRIMARY KEY(project_scope_id,host,path_key)
);

ALTER TABLE orchestration_tasks ADD COLUMN declared_digest TEXT;
