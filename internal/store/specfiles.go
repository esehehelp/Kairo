package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"kairo/internal/orchestration"
)

// ErrSpecFileRefused: an apply of a project from a file it is not declared
// from, or a change of its files that cannot be made (issues #51, #52).
var ErrSpecFileRefused = errors.New("spec file refused")

// specFileRow is a file a project is declared from, as the daemon keeps it.
type specFileRow struct {
	orchestration.SpecFile
	key string
}

func projectSpecFilesTx(ctx context.Context, q queryer, projectScopeID string) ([]specFileRow, error) {
	var out []specFileRow
	err := eachRow(ctx, q, `SELECT role,host,path,path_key FROM project_spec_files WHERE project_scope_id=$1 ORDER BY role,host,path_key`, []any{projectScopeID}, func(rows *sql.Rows) error {
		var r specFileRow
		if err := rows.Scan(&r.Role, &r.Host, &r.Path, &r.key); err != nil {
			return err
		}
		out = append(out, r)
		return nil
	})
	return out, err
}

func sameSpecFile(r specFileRow, f orchestration.SpecFile) bool {
	return strings.EqualFold(r.Host, f.Host) && r.key == orchestration.SpecPathKey(f.Path)
}

func checkSpecFile(f orchestration.SpecFile) error {
	switch {
	case strings.TrimSpace(f.Host) == "" || strings.TrimSpace(f.Path) == "":
		return fmt.Errorf("%w: a spec file needs its host and path", ErrSpecFileRefused)
	case !orchestration.SpecPathAbsolute(f.Path):
		return fmt.Errorf("%w: %s is no absolute path", ErrSpecFileRefused, f.Path)
	case f.Role != orchestration.SpecRoleOf(f.Path):
		return fmt.Errorf("%w: %s is a %s file by its name, not a %s file", ErrSpecFileRefused, f, orchestration.SpecRoleOf(f.Path), f.Role)
	}
	return nil
}

func insertSpecFileTx(ctx context.Context, tx *sql.Tx, projectScopeID string, f orchestration.SpecFile) error {
	if err := checkSpecFile(f); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO project_spec_files(project_scope_id,role,host,path,path_key,registered_at) VALUES($1,$2,$3,$4,$5,$6)
		ON CONFLICT(project_scope_id,host,path_key) DO NOTHING`, projectScopeID, f.Role, f.Host, f.Path, orchestration.SpecPathKey(f.Path), now())
	return err
}

func describeSpecFiles(rows []specFileRow) string {
	names := make([]string, 0, len(rows))
	for _, r := range rows {
		names = append(names, r.SpecFile.String())
	}
	return strings.Join(names, ", ")
}

// checkSpecFilesTx refuses an apply of project from files it is not declared
// from: every file of the apply must be one of the project's, in its role. A
// project with no file yet is declared from the apply's from now on. One
// declared from a kairo_project.toml takes no spec file holding both any
// more (it was split).
func checkSpecFilesTx(ctx context.Context, tx *sql.Tx, projectScopeID, project string, files []orchestration.SpecFile) error {
	for _, f := range files {
		if err := checkSpecFile(f); err != nil {
			return err
		}
	}
	known, err := projectSpecFilesTx(ctx, tx, projectScopeID)
	if err != nil {
		return err
	}
	if len(known) == 0 {
		for _, f := range files {
			if err := insertSpecFileTx(ctx, tx, projectScopeID, f); err != nil {
				return err
			}
		}
		return nil
	}
	var projectFiles []specFileRow
	for _, r := range known {
		if r.Role == orchestration.SpecRoleProject {
			projectFiles = append(projectFiles, r)
		}
	}
	for _, f := range files {
		// split: no spec file holding both, registered or not (a merge may
		// have brought one)
		if f.Role == orchestration.SpecRoleSpec && len(projectFiles) > 0 {
			return fmt.Errorf("%w: project %s is declared from %s (it was split): apply that directory, not %s", ErrSpecFileRefused, project, describeSpecFiles(projectFiles), f)
		}
		found := false
		for _, r := range known {
			found = found || sameSpecFile(r, f)
		}
		if found {
			continue
		}
		return fmt.Errorf("%w: project %s is declared from %s, not %s (one place per file: kairo project files %s --add or --move changes them)", ErrSpecFileRefused, project, describeSpecFiles(known), f, project)
	}
	return nil
}

// SpecFilesChange changes the files a project is declared from (kairo project
// files): Add takes more (another repository's kairo_task.toml), Drop lets
// one go, Move puts one at another place (Move[i][0] to Move[i][1]).
type SpecFilesChange struct {
	Add  []orchestration.SpecFile    `json:"add,omitempty"`
	Drop []orchestration.SpecFile    `json:"drop,omitempty"`
	Move [][2]orchestration.SpecFile `json:"move,omitempty"`
}

// ProjectSpecFiles are the files project is declared from.
func (s *Store) ProjectSpecFiles(ctx context.Context, project string) ([]orchestration.SpecFile, error) {
	var scopeID string
	err := s.db.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, project).Scan(&scopeID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: project %q", ErrNotFound, project)
	}
	if err != nil {
		return nil, err
	}
	rows, err := projectSpecFilesTx(ctx, s.db, scopeID)
	if err != nil {
		return nil, err
	}
	out := make([]orchestration.SpecFile, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.SpecFile)
	}
	return out, nil
}

// ChangeProjectSpecFiles makes change to the files project is declared from
// (event spec_files_changed). A project keeps at most one kairo_project.toml.
func (s *Store) ChangeProjectSpecFiles(ctx context.Context, project string, change SpecFilesChange) ([]orchestration.SpecFile, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var scopeID string
	err = tx.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, project).Scan(&scopeID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: project %q", ErrNotFound, project)
	}
	if err != nil {
		return nil, err
	}
	drop := func(f orchestration.SpecFile) error {
		result, err := tx.ExecContext(ctx, `DELETE FROM project_spec_files WHERE project_scope_id=$1 AND lower(host)=lower($2) AND path_key=$3`, scopeID, f.Host, orchestration.SpecPathKey(f.Path))
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n == 0 {
			return fmt.Errorf("%w: project %s is not declared from %s", ErrSpecFileRefused, project, f)
		}
		return nil
	}
	for _, m := range change.Move {
		if err := drop(m[0]); err != nil {
			return nil, err
		}
		if err := insertSpecFileTx(ctx, tx, scopeID, m[1]); err != nil {
			return nil, err
		}
	}
	for _, f := range change.Drop {
		if err := drop(f); err != nil {
			return nil, err
		}
	}
	for _, f := range change.Add {
		if err := insertSpecFileTx(ctx, tx, scopeID, f); err != nil {
			return nil, err
		}
	}
	rows, err := projectSpecFilesTx(ctx, tx, scopeID)
	if err != nil {
		return nil, err
	}
	projects := 0
	out := make([]orchestration.SpecFile, 0, len(rows))
	for _, r := range rows {
		if r.Role == orchestration.SpecRoleProject {
			projects++
		}
		out = append(out, r.SpecFile)
	}
	if projects > 1 {
		return nil, fmt.Errorf("%w: project %s would be declared from %d %s files (one only)", ErrSpecFileRefused, project, projects, orchestration.ProjectFileName)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	if err := appendCoordinationEventTx(ctx, tx, "spec_files_changed", &scopeID, "project", scopeID, nil, map[string]any{"change": change, "files": out}); err != nil {
		return nil, err
	}
	return out, tx.Commit()
}
