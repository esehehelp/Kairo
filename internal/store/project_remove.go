package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"kairo/internal/store/data"
)

type RemoveProjectRequest struct {
	Project string `json:"project"`
	DryRun  bool   `json:"dry_run,omitempty"`
	Actor   string `json:"actor,omitempty"`
}

type RemoveProjectResult struct {
	Project    string `json:"project"`
	Tasks      int64  `json:"tasks"`
	Executions int64  `json:"executions"`
	Objects    int64  `json:"objects"`
	Dropped    int64  `json:"dropped"`
	Waiting    int64  `json:"waiting"`
	Removed    bool   `json:"removed"`
	DryRun     bool   `json:"dry_run,omitempty"`
}

var (
	ErrProjectRemovalRefused = errors.New("project not removed")
	ErrProjectRemoving       = data.ErrProjectRemoving
)

const projectScopesSQL = `WITH RECURSIVE s(id,depth) AS (SELECT id,0 FROM coordination_scopes WHERE id=$1
	UNION ALL SELECT c.id,s.depth+1 FROM coordination_scopes c JOIN s ON c.parent_id=s.id)`

const projectExecutionsSQL = `SELECT id FROM execution_requests WHERE project_scope_id=$1`

const projectObjectsSQL = `SELECT id FROM data_objects WHERE project_scope_id=$1`

const projectDataLeftSQL = `SELECT (SELECT COUNT(*) FROM object_copies WHERE object_id IN(` + projectObjectsSQL + `))
	+(SELECT COUNT(*) FROM object_placements WHERE object_id IN(` + projectObjectsSQL + `))
	+(SELECT COUNT(*) FROM output_landings WHERE object_id IN(` + projectObjectsSQL + `))`

func (s *Store) RemoveProject(ctx context.Context, req RemoveProjectRequest) (RemoveProjectResult, error) {
	out := RemoveProjectResult{Project: req.Project, DryRun: req.DryRun}
	if req.Project == ControlProject {
		return out, fmt.Errorf("%w: project %s is Kairo's own", ErrProjectRemovalRefused, req.Project)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var project string
	err = tx.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, req.Project).Scan(&project)
	if errors.Is(err, sql.ErrNoRows) {
		return out, fmt.Errorf("%w: project %s", ErrNotFound, req.Project)
	}
	if err != nil {
		return out, err
	}
	if err = removableProjectTx(ctx, tx, project, req.Project); err != nil {
		return out, err
	}
	if err = forgetRetiredPlacementsTx(ctx, tx, project, req.Project); err != nil {
		return out, err
	}
	objects, why, err := heldProjectDataTx(ctx, tx, project)
	if err != nil {
		return out, err
	}
	if len(why) > 0 {
		return out, fmt.Errorf("%w: project %s has data not to delete now: %s", ErrProjectRemovalRefused, req.Project, strings.Join(why, "; "))
	}
	stamp := now()
	for _, o := range objects {
		if o.dropped || o.copies+o.placed == 0 {
			continue
		}
		if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET lifecycle='temporal',dropped_at=$1,updated_at=$1 WHERE id=$2 AND dropped_at IS NULL`, stamp, o.id); err != nil {
			return out, err
		}
		if err = appendCoordinationEventTx(ctx, tx, "data_dropped", &project, "object", o.id, nil, map[string]any{
			"actor": req.Actor, "reason": "project " + req.Project + " removed", "copies": o.copies, "placements": o.placed}); err != nil {
			return out, err
		}
		out.Dropped++
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO project_removals(project_scope_id,project,actor,requested_at) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, project, req.Project, req.Actor, stamp); err != nil {
		return out, err
	}
	if err = tx.QueryRowContext(ctx, projectDataLeftSQL, project).Scan(&out.Waiting); err != nil {
		return out, err
	}
	if out.Waiting == 0 {
		if err = deleteProjectTx(ctx, tx, project, req.Project, req.Actor, &out); err != nil {
			return out, err
		}
		out.Removed = true
	} else if err = tx.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM orchestration_tasks WHERE project_scope_id=$1),(SELECT COUNT(*) FROM execution_requests WHERE project_scope_id=$1),
		(SELECT COUNT(*) FROM data_objects WHERE project_scope_id=$1)`, project).Scan(&out.Tasks, &out.Executions, &out.Objects); err != nil {
		return out, err
	}
	if req.DryRun {
		return out, nil
	}
	return out, tx.Commit()
}

func (s *Store) FinishProjectRemovals(ctx context.Context) ([]string, error) {
	type removal struct{ id, project, actor string }
	var pending []removal
	err := eachRow(ctx, s.db, `SELECT project_scope_id,project,COALESCE(actor,'') FROM project_removals ORDER BY requested_at`, nil, func(rows *sql.Rows) error {
		var r removal
		if err := rows.Scan(&r.id, &r.project, &r.actor); err != nil {
			return err
		}
		pending = append(pending, r)
		return nil
	})
	if err != nil {
		return nil, err
	}
	var removed []string
	var errs []error
	for _, r := range pending {
		done, err := s.finishProjectRemoval(ctx, r.id, r.project, r.actor)
		if err != nil {
			errs = append(errs, fmt.Errorf("project %s: %w", r.project, err))
			continue
		}
		if done {
			removed = append(removed, r.project)
		}
	}
	return removed, errors.Join(errs...)
}

func (s *Store) finishProjectRemoval(ctx context.Context, project, name, actor string) (bool, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var asked bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM project_removals WHERE project_scope_id=$1)`, project).Scan(&asked); err != nil || !asked {
		return false, err
	}
	if err = forgetRetiredPlacementsTx(ctx, tx, project, name); err != nil {
		return false, err
	}
	var left int64
	if err = tx.QueryRowContext(ctx, projectDataLeftSQL, project).Scan(&left); err != nil || left > 0 {
		return false, err
	}
	if err = removableProjectTx(ctx, tx, project, name); err != nil {
		return false, err
	}
	_, held, err := heldProjectDataTx(ctx, tx, project)
	if err != nil {
		return false, err
	}
	if len(held) > 0 {
		return false, fmt.Errorf("%w: project %s has data not to delete now: %s", ErrProjectRemovalRefused, name, strings.Join(held, "; "))
	}
	var out RemoveProjectResult
	if err = deleteProjectTx(ctx, tx, project, name, actor, &out); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

type projectObject struct {
	id                         string
	dropped                    bool
	copies, unverified, placed int
}

func heldProjectDataTx(ctx context.Context, tx *sql.Tx, project string) ([]projectObject, []string, error) {
	type row struct {
		projectObject
		state, transfer, source  string
		kept, released, packHere bool
		fetching, landing        int
	}
	var rows []row
	err := eachRow(ctx, tx, `SELECT d.id,d.state,COALESCE(d.transfer_state,''),d.source_state,d.dropped_at IS NOT NULL,
		d.source_state=$2 AND d.state='packed',d.kind IN('output','scratch') OR d.kind='import' AND d.delete_source,`+data.PackOnNodeSQL+`,
		(SELECT COUNT(*) FROM object_copies WHERE object_id=d.id),(SELECT COUNT(*) FROM object_copies WHERE object_id=d.id AND state<>'verified'),
		(SELECT COUNT(*) FROM object_placements WHERE object_id=d.id),(SELECT COUNT(*) FROM object_placements WHERE object_id=d.id AND state='fetching'),
		(SELECT COUNT(*) FROM output_landings WHERE object_id=d.id)
		FROM data_objects d WHERE d.project_scope_id=$1 ORDER BY d.created_at,d.id`, []any{project, data.SourceKept}, func(r *sql.Rows) error {
		var o row
		if err := r.Scan(&o.id, &o.state, &o.transfer, &o.source, &o.dropped, &o.kept, &o.released, &o.packHere, &o.copies, &o.unverified, &o.placed, &o.fetching, &o.landing); err != nil {
			return err
		}
		rows = append(rows, o)
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	objects := make([]projectObject, 0, len(rows))
	var why []string
	for _, o := range rows {
		objects = append(objects, o.projectObject)
		switch {
		case o.kept && o.released:
			why = append(why, o.id+" keeps its source directory on its node (kairo data release it first)")
		case o.state == "packing":
			why = append(why, o.id+" is being packed")
		case o.source == data.SourceDeleting || o.source == data.SourceEvicting:
			why = append(why, o.id+" has its source directory being deleted on its node")
		case o.transfer != "":
			why = append(why, o.id+" has a pack to bring it to a node being made or on its node still")
		case o.unverified > 0:
			why = append(why, o.id+" is being copied")
		case o.fetching > 0:
			why = append(why, o.id+" is being brought to a node")
		case o.landing > 0:
			why = append(why, o.id+" is landing")
		case o.packHere:
			why = append(why, o.id+" has its pack on its node still (it goes once copied to a durable store)")
		case !o.dropped && o.copies+o.placed > 0:
			pinned, err := data.PinnedSourceTx(ctx, tx, o.id)
			if err != nil {
				return nil, nil, err
			}
			if pinned != "" {
				why = append(why, o.id+" is in use: "+pinned)
			}
		}
	}
	return objects, why, nil
}

func forgetRetiredPlacementsTx(ctx context.Context, tx *sql.Tx, project, name string) error {
	type forgotten struct{ objectID, storeID, node, state string }
	var gone []forgotten
	err := eachRow(ctx, tx, `DELETE FROM object_placements p USING executors x JOIN nodes n ON n.id=x.node_id
		WHERE x.id=p.executor_id AND NOT n.enabled AND p.object_id IN(`+projectObjectsSQL+`) RETURNING p.object_id,p.store_id,n.id,p.state`, []any{project}, func(r *sql.Rows) error {
		var f forgotten
		if err := r.Scan(&f.objectID, &f.storeID, &f.node, &f.state); err != nil {
			return err
		}
		gone = append(gone, f)
		return nil
	})
	if err != nil {
		return err
	}
	for _, f := range gone {
		if err = appendCoordinationEventTx(ctx, tx, "placement_forgotten", nil, "object", f.objectID, nil, map[string]any{
			"store_id": f.storeID, "node": f.node, "state": f.state, "reason": "its node is retired, and project " + name + " is removed"}); err != nil {
			return err
		}
	}
	return nil
}

func projectRemovingTx(ctx context.Context, tx *sql.Tx, project string) error {
	return data.ProjectRemovingTx(ctx, tx, project)
}

func removableProjectTx(ctx context.Context, tx *sql.Tx, project, name string) error {
	var unended, live, ran, cached, produced int
	if err := tx.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM orchestration_tasks WHERE project_scope_id=$1 AND state IN('pending','running','blocked')),
		(SELECT COUNT(*) FROM execution_requests WHERE project_scope_id=$1 AND state<>'terminal'),
		(SELECT COUNT(*) FROM (`+projectExecutionsSQL+`) e WHERE EXISTS(SELECT 1 FROM attempts WHERE execution_id=e.id) OR EXISTS(SELECT 1 FROM leases WHERE execution_id=e.id)
			OR EXISTS(SELECT 1 FROM gang_members gm JOIN gang_placements gp ON gp.gang_id=gm.gang_id WHERE gm.execution_id=e.id) OR EXISTS(SELECT 1 FROM commands WHERE execution_id=e.id)
			OR EXISTS(SELECT 1 FROM output_landings WHERE execution_id=e.id) OR EXISTS(SELECT 1 FROM bench_runs WHERE execution_id=e.id)
			OR EXISTS(SELECT 1 FROM control_dumps WHERE execution_id=e.id OR base_execution_id=e.id) OR EXISTS(SELECT 1 FROM control_source_runs WHERE execution_id=e.id)),
		(SELECT COUNT(*) FROM project_caches WHERE project_scope_id=$1),
		(SELECT COUNT(*) FROM data_objects d JOIN orchestration_tasks t ON t.task_scope_id=d.producer_task_scope_id WHERE t.project_scope_id=$1 AND d.project_scope_id IS DISTINCT FROM $1)`,
		project).Scan(&unended, &live, &ran, &cached, &produced); err != nil {
		return err
	}
	var why []string
	for _, r := range []struct {
		n    int
		what string
	}{
		{unended, "tasks not ended (cancel them: kairo task cancel)"},
		{live, "executions not ended"},
		{ran, "executions that ran or were placed (only a project nothing of which ran is removed)"},
		{cached, "caches on nodes"},
		{produced, "data objects of other projects its tasks made"},
	} {
		if r.n > 0 {
			why = append(why, fmt.Sprintf("%d %s", r.n, r.what))
		}
	}
	if len(why) > 0 {
		return fmt.Errorf("%w: project %s has %s", ErrProjectRemovalRefused, name, strings.Join(why, "; "))
	}
	return nil
}

func deleteProjectTx(ctx context.Context, tx *sql.Tx, project, name, actor string, out *RemoveProjectResult) error {
	exec := func(query string) (int64, error) {
		result, err := tx.ExecContext(ctx, query, project)
		if err != nil {
			return 0, err
		}
		return result.RowsAffected()
	}
	var err error
	for _, query := range []string{
		`DELETE FROM object_reads WHERE object_id IN(` + projectObjectsSQL + `)`,
		`DELETE FROM manual_fetches WHERE object_id IN(` + projectObjectsSQL + `)`,
		`DELETE FROM placement_parts WHERE object_id IN(` + projectObjectsSQL + `)`,
		`DELETE FROM landing_parts WHERE part_id IN(` + projectObjectsSQL + `)`,
		`UPDATE data_objects SET regenerated_as=NULL WHERE regenerated_as IN(` + projectObjectsSQL + `)`,
	} {
		if _, err = exec(query); err != nil {
			return err
		}
	}
	if out.Objects, err = exec(`DELETE FROM data_objects WHERE project_scope_id=$1`); err != nil {
		return err
	}
	ownTasks := `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1`
	for _, query := range []string{
		`DELETE FROM admission_blocks WHERE execution_id IN(` + projectExecutionsSQL + `)`,
		`DELETE FROM admission_waits WHERE execution_id IN(` + projectExecutionsSQL + `)`,
		`DELETE FROM admission_wait_history WHERE execution_id IN(` + projectExecutionsSQL + `)`,
		`DELETE FROM resource_requests WHERE execution_id IN(` + projectExecutionsSQL + `)`,
		`DELETE FROM gang_members WHERE gang_id IN(SELECT id FROM execution_gangs WHERE leader_execution_id IN(` + projectExecutionsSQL + `)) OR execution_id IN(` + projectExecutionsSQL + `)`,
		`DELETE FROM execution_gangs WHERE leader_execution_id IN(` + projectExecutionsSQL + `)`,
		`DELETE FROM force_stops WHERE execution_id IN(` + projectExecutionsSQL + `)`,
		`DELETE FROM pause_targets WHERE execution_id IN(` + projectExecutionsSQL + `)`,
		`DELETE FROM orchestration_task_executions WHERE execution_id IN(` + projectExecutionsSQL + `) OR task_scope_id IN(` + ownTasks + `)`,
		`DELETE FROM orchestration_task_reruns WHERE predecessor_execution_id IN(` + projectExecutionsSQL + `) OR task_scope_id IN(` + ownTasks + `)`,
		`DELETE FROM orchestration_decisions WHERE execution_id IN(` + projectExecutionsSQL + `) OR task_scope_id IN(` + ownTasks + `)`,
		`DELETE FROM orchestration_task_dependencies WHERE task_scope_id IN(` + ownTasks + `) OR dependency_task_scope_id IN(` + ownTasks + `)`,
	} {
		if _, err = exec(query); err != nil {
			return err
		}
	}
	if out.Executions, err = exec(`DELETE FROM execution_requests WHERE project_scope_id=$1`); err != nil {
		return err
	}
	if out.Tasks, err = exec(`DELETE FROM orchestration_tasks WHERE project_scope_id=$1`); err != nil {
		return err
	}
	operations := projectScopesSQL + ` SELECT id FROM pause_operations WHERE scope_id IN(SELECT id FROM s)`
	for _, query := range []string{
		`DELETE FROM pause_targets WHERE operation_id IN(` + operations + `)`,
		`DELETE FROM force_stops WHERE operation_id IN(` + operations + `)`,
		`DELETE FROM force_stop_operations WHERE operation_id IN(` + operations + `)`,
		projectScopesSQL + ` DELETE FROM pause_operations WHERE scope_id IN(SELECT id FROM s)`,
		projectScopesSQL + ` DELETE FROM lease_gate_snapshots WHERE scope_id IN(SELECT id FROM s)`,
		projectScopesSQL + ` DELETE FROM admission_gates WHERE scope_id IN(SELECT id FROM s)`,
		`DELETE FROM coordination_events WHERE project_scope_id=$1`,
		`DELETE FROM project_declarations WHERE project_scope_id=$1`,
		`DELETE FROM project_sources WHERE project_scope_id=$1`,
		`DELETE FROM project_spec_files WHERE project_scope_id=$1`,
		`DELETE FROM project_removals WHERE project_scope_id=$1`,
	} {
		if _, err = exec(query); err != nil {
			return err
		}
	}
	for {
		removed, err := exec(projectScopesSQL + ` DELETE FROM coordination_scopes c WHERE c.id IN(SELECT id FROM s)
			AND NOT EXISTS(SELECT 1 FROM coordination_scopes k WHERE k.parent_id=c.id)`)
		if err != nil {
			return err
		}
		if removed == 0 {
			break
		}
	}
	var left bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM coordination_scopes WHERE id=$1)`, project).Scan(&left); err != nil {
		return err
	}
	if left {
		return fmt.Errorf("%w: project %s keeps scopes it could not remove", ErrProjectRemovalRefused, name)
	}
	return appendCoordinationEventTx(ctx, tx, "project_removed", nil, "project", project, nil, map[string]any{
		"project": name, "tasks": out.Tasks, "executions": out.Executions, "objects": out.Objects, "actor": actor})
}
