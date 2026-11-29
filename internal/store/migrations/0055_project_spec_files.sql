-- The files a project is declared from (specfiles.go, issues #51 and #52): its kairo_project.toml, the kairo_task.toml
-- beside it and in its other repositories, or one spec file holding both, each where the apply read it (host and
-- path). An apply from a file the project has not been declared from is refused; the first apply of a project
-- remembers its files, and `kairo project files` changes them.
CREATE TABLE project_spec_files(
 project_scope_id TEXT NOT NULL REFERENCES coordination_scopes(id),
 role TEXT NOT NULL CHECK(role IN('project','task','spec')),
 host TEXT NOT NULL,
 path TEXT NOT NULL,
 -- the path as two spellings of it share it (orchestration.SpecPathKey)
 path_key TEXT NOT NULL,
 registered_at TEXT NOT NULL,
 PRIMARY KEY(project_scope_id,host,path_key)
);

-- A task's digest as written, before [defaults] was merged into it (orchestration.Manifest.DeclaredDigests): once
-- only the defaults changed, the task is still the one declared, and keeps the expansion it was declared with.
ALTER TABLE orchestration_tasks ADD COLUMN declared_digest TEXT;
