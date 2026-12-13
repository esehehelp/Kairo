package data

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"path"
	"strings"
	"unicode"

	"kairo/internal/id"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const ObjectImport = "import"

type ImportRequest struct {
	Project       string   `json:"project"`
	Node          string   `json:"node"`
	Paths         []string `json:"paths"`
	Name          string   `json:"name,omitempty"`
	DeleteSource  bool     `json:"delete_source,omitempty"`
	RegenerableBy string   `json:"regenerable_by,omitempty"`
}

type ImportedObject struct {
	ObjectID   string `json:"object_id"`
	Name       string `json:"name"`
	Path       string `json:"path"`
	StoreID    string `json:"store_id"`
	ExecutorID string `json:"executor_id"`
}

var ErrImportRefused = errors.New("import refused")

const maxImportPaths = 1000

func checkDataName(name string) error {
	switch {
	case name == "" || len(name) > 200:
		return fmt.Errorf("%w: a name is 1 to 200 characters, not %q", ErrImportRefused, name)
	case strings.ContainsFunc(name, unicode.IsControl):
		return fmt.Errorf("%w: name %q contains a control character", ErrImportRefused, name)
	case strings.TrimSpace(name) != name:
		return fmt.Errorf("%w: name %q starts or ends with a space", ErrImportRefused, name)
	}
	return nil
}

func importOwnership(declared []machine.Store, nodeID, storeID, root, dir string) string {
	var store *machine.Store
	for i := range declared {
		if declared[i].ID == storeID {
			store = &declared[i]
		}
	}
	switch {
	case store == nil:
		return "store " + storeID + " is no longer declared"
	case store.Class != machine.StoreVolatile:
		return "store " + storeID + " is no longer volatile"
	case store.Node != nodeID:
		return "store " + storeID + " is no longer on node " + nodeID
	case store.Root != root:
		return "store " + storeID + " has moved from " + root + " to " + store.Root
	case machine.CheckDataPath(dir) != nil:
		return dir + " is not a directory an import can name"
	}
	for _, other := range declared {
		if other.Node == nodeID && machine.RootsOverlap(dir, other.Root) && !inIntake(other, dir) {
			return dir + " overlaps store " + other.ID + " (" + other.Class + ", " + other.Root + ")"
		}
	}
	return ""
}

const IntakeDir = "intake"

func intakeOf(root string) string {
	return strings.TrimRight(root, `/\`) + "/" + IntakeDir
}

func inIntake(s machine.Store, dir string) bool {
	in := intakeOf(s.Root)
	return s.Class == machine.StoreDurable && s.MovedFrom == "" && machine.PathUnder(dir, in) && machine.StoreRootKey(dir) != machine.StoreRootKey(in)
}

func driveOf(p string) string {
	if len(p) >= 2 && p[1] == ':' {
		return strings.ToLower(p[:1])
	}
	return ""
}

var ErrProjectRemoving = errors.New("the project is being removed")

func ProjectRemovingTx(ctx context.Context, q dbtx.Queryer, project string) error {
	var removing bool
	if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM project_removals r JOIN coordination_scopes p ON p.id=r.project_scope_id WHERE p.kind='project' AND p.external_key=$1)`, project).Scan(&removing); err != nil {
		return err
	}
	if removing {
		return fmt.Errorf("%w: project %s (it goes once the copies of its data are deleted)", ErrProjectRemoving, project)
	}
	return nil
}

func (s *Store) ImportData(ctx context.Context, req ImportRequest) ([]ImportedObject, error) {
	if len(req.Paths) == 0 || len(req.Paths) > maxImportPaths {
		return nil, fmt.Errorf("%w: an import names 1 to %d directories, not %d", ErrImportRefused, maxImportPaths, len(req.Paths))
	}
	if req.Name != "" {
		if err := checkDataName(req.Name); err != nil {
			return nil, err
		}
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var projectID string
	err = tx.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, req.Project).Scan(&projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: unknown project %q", ErrImportRefused, req.Project)
	}
	if err != nil {
		return nil, err
	}
	if err = ProjectRemovingTx(ctx, tx, req.Project); err != nil {
		return nil, err
	}
	lifecycle, producer := LifecycleDurable, any(nil)
	if req.RegenerableBy != "" {
		if req.DeleteSource {
			return nil, fmt.Errorf("%w: temporal data stays where it is: --regenerable-by and --delete-source together", ErrImportRefused)
		}
		scope, err := regenerableTaskTx(ctx, tx, projectID, req.RegenerableBy)
		if err != nil {
			return nil, err
		}
		lifecycle, producer = LifecycleTemporal, scope
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	type packer = placementStore
	packers, err := placementStoresTx(ctx, tx, declared, req.Node)
	if err != nil {
		return nil, err
	}
	if len(packers) == 0 {
		return nil, fmt.Errorf("%w: node %q has no volatile store an executor packs on (none declared, or none an enabled executor serves)", ErrImportRefused, req.Node)
	}
	stores := make([]machine.Store, len(packers))
	for i, p := range packers {
		stores[i] = p.store
	}
	room, err := fetchRoomTx(ctx, tx, stores, "")
	if err != nil {
		return nil, err
	}
	packerOf := func(dir string) packer {
		var own *packer
		bestLen := -1
		for i, p := range packers {
			if fs := machine.StoreRootKey(p.store.Filesystem); machine.PathUnder(dir, p.store.Filesystem) && len(fs) > bestLen {
				own, bestLen = &packers[i], len(fs)
			}
		}
		if own != nil && room[own.store.ID] > 0 {
			return *own
		}
		best := packers[0]
		for _, p := range packers[1:] {
			if room[p.store.ID] > room[best.store.ID] {
				best = p
			}
		}
		if room[best.store.ID] <= 0 && own != nil {
			return *own
		}
		return best
	}
	type importing struct {
		objectID, dir, project, name, storeID, executorID, sourceState string
		deleteSource                                                   bool
	}
	var busy []importing
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.source_path,COALESCE(d.project_scope_id,''),COALESCE(d.name,''),d.store_id,d.executor_id,d.source_state,d.delete_source
		FROM data_objects d JOIN executors x ON x.id=d.executor_id
		WHERE d.kind='import' AND x.node_id=$1 AND (d.state='packing' OR d.source_state IN('present','deleting','evicting'))`, []any{req.Node}, func(rows *sql.Rows) error {
		var b importing
		if err := rows.Scan(&b.objectID, &b.dir, &b.project, &b.name, &b.storeID, &b.executorID, &b.sourceState, &b.deleteSource); err != nil {
			return err
		}
		busy = append(busy, b)
		return nil
	})
	if err != nil {
		return nil, err
	}
	var keptOver []importing
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.source_path,COALESCE(d.project_scope_id,'') FROM data_objects d JOIN executors x ON x.id=d.executor_id
		WHERE d.kind='import' AND x.node_id=$1 AND d.delete_source AND d.source_state=$2 ORDER BY d.created_at,d.id`, []any{req.Node, SourceKept}, func(rows *sql.Rows) error {
		b := importing{deleteSource: true}
		if err := rows.Scan(&b.objectID, &b.dir, &b.project); err != nil {
			return err
		}
		keptOver = append(keptOver, b)
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]ImportedObject, 0, len(req.Paths))
	t := dbtx.Now()
	for _, dir := range req.Paths {
		if err := machine.CheckDataPath(dir); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrImportRefused, err)
		}
		p := packerOf(dir)
		packStore, packExecutor := p.store, p.executor
		posix := strings.HasPrefix(packStore.Root, "/")
		if strings.HasPrefix(dir, "/") != posix {
			return nil, fmt.Errorf("%w: %s is not a path of node %s's store %s (%s)", ErrImportRefused, dir, req.Node, packStore.ID, packStore.Root)
		}
		if req.DeleteSource && !posix && driveOf(dir) != driveOf(packStore.Root) {
			return nil, fmt.Errorf("%w: %s is deleted once copied only on the drive of store %s (%s)", ErrImportRefused, dir, packStore.ID, packStore.Root)
		}
		if why := importOwnership(declared, req.Node, packStore.ID, packStore.Root, dir); why != "" {
			return nil, fmt.Errorf("%w: %s", ErrImportRefused, why)
		}
		upgraded := false
		for _, b := range busy {
			if !machine.RootsOverlap(dir, b.dir) {
				continue
			}
			if req.DeleteSource && !b.deleteSource && b.sourceState == "present" && b.project == projectID &&
				machine.StoreRootKey(dir) == machine.StoreRootKey(b.dir) {
				if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET delete_source=TRUE,updated_at=$1 WHERE id=$2 AND source_state='present'`, t, b.objectID); err != nil {
					return nil, err
				}
				if err = dbtx.AppendEvent(ctx, tx, "import_delete_source", &projectID, "object", b.objectID, nil, map[string]any{"path": b.dir}); err != nil {
					return nil, err
				}
				out = append(out, ImportedObject{ObjectID: b.objectID, Name: b.name, Path: b.dir, StoreID: b.storeID, ExecutorID: b.executorID})
				upgraded = true
				break
			}
			return nil, fmt.Errorf("%w: %s overlaps %s, being imported as %s", ErrImportRefused, dir, b.dir, b.objectID)
		}
		if upgraded {
			continue
		}
		base := path.Base(machine.StoreRootKey(dir))
		name := base
		switch {
		case req.Name != "" && len(req.Paths) == 1:
			name = req.Name
		case req.Name != "":
			name = req.Name + "/" + base
		}
		if err := checkDataName(name); err != nil {
			return nil, err
		}
		objectID := id.New("obj")
		if err := checkMade(recObject, "packing"); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,name,delete_source,lifecycle,producer_task_scope_id,created_at,updated_at)
			VALUES($1,'import',$1,$2,$3,$4,$5,$6,'packing',$7,$8,$9,$10,$11,$12)`, objectID, packStore.ID, packExecutor, packStore.Root, dir, projectID, name, req.DeleteSource, lifecycle, producer, t, t); err != nil {
			return nil, err
		}
		if err = dbtx.AppendEvent(ctx, tx, "import_ordered", &projectID, "object", objectID, nil, map[string]any{"node": req.Node, "path": dir, "name": name,
			"store_id": packStore.ID, "executor_id": packExecutor, "delete_source": req.DeleteSource}); err != nil {
			return nil, err
		}
		for i, k := range keptOver {
			if !k.deleteSource || !machine.RootsOverlap(dir, k.dir) {
				continue
			}
			if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET delete_source=FALSE,updated_at=$1 WHERE id=$2`, t, k.objectID); err != nil {
				return nil, err
			}
			var project *string
			if k.project != "" {
				project = &keptOver[i].project
			}
			if err = dbtx.AppendEvent(ctx, tx, "import_delete_source_withdrawn", project, "object", k.objectID, nil, map[string]any{"path": k.dir, "imported_again_as": objectID, "imported_path": dir}); err != nil {
				return nil, err
			}
			keptOver[i].deleteSource = false
		}
		busy = append(busy, importing{objectID: objectID, dir: dir, project: projectID, name: name, storeID: packStore.ID, executorID: packExecutor, sourceState: "present", deleteSource: req.DeleteSource})
		out = append(out, ImportedObject{ObjectID: objectID, Name: name, Path: dir, StoreID: packStore.ID, ExecutorID: packExecutor})
	}
	return out, tx.Commit()
}

type DataObject struct {
	ID                  string  `json:"id"`
	Kind                string  `json:"kind"`
	Name                *string `json:"name,omitempty"`
	Project             *string `json:"project,omitempty"`
	Task                *string `json:"task,omitempty"`
	Node                string  `json:"node"`
	StoreID             string  `json:"store_id"`
	SourceID            string  `json:"source_id"`
	SourcePath          string  `json:"source_path"`
	State               string  `json:"state"`
	SourceState         string  `json:"source_state"`
	SourceReason        *string `json:"source_reason,omitempty"`
	DeleteSource        bool    `json:"delete_source"`
	Lifecycle           string  `json:"lifecycle"`
	RegeneratedAs       *string `json:"regenerated_as,omitempty"`
	RegeneratedFrom     *string `json:"regenerated_from,omitempty"`
	RegenerationProblem *string `json:"regeneration_problem,omitempty"`
	PackProblem         *string `json:"pack_problem,omitempty"`
	Files               *int64  `json:"files,omitempty"`
	ContentBytes        *int64  `json:"content_bytes,omitempty"`
	PackBytes           *int64  `json:"pack_bytes,omitempty"`
	Copies              int     `json:"copies"`
	CopyPath            *string `json:"copy_path,omitempty"`
	CreatedAt           string  `json:"created_at"`
	PackedAt            *string `json:"packed_at,omitempty"`
}

type DataObjectFilter struct {
	Project   string
	Kind      string
	Task      string
	Execution string
	Limit     int
	Before    string
}

var ErrBadCursor = errors.New("the cursor is not one this server gave")

func listCursor(createdAt, id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(createdAt + " " + id))
}

func parseListCursor(cursor string) (string, string, error) {
	body, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", "", ErrBadCursor
	}
	createdAt, id, ok := strings.Cut(string(body), " ")
	if !ok || createdAt == "" || id == "" {
		return "", "", ErrBadCursor
	}
	return createdAt, id, nil
}

func (s *Store) DataObjects(ctx context.Context, filter DataObjectFilter) ([]DataObject, error) {
	out, _, err := s.DataObjectsPage(ctx, filter)
	return out, err
}

func (s *Store) DataObjectsPage(ctx context.Context, filter DataObjectFilter) ([]DataObject, string, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 200
	}
	var beforeAt, beforeID string
	if filter.Before != "" {
		var err error
		if beforeAt, beforeID, err = parseListCursor(filter.Before); err != nil {
			return nil, "", err
		}
	}
	where := `WHERE ($1='' OR p.external_key=$1) AND ($2='' AND d.kind<>'output-move' OR d.kind=$2) AND ($4='' OR (d.created_at,d.id)<($4,$5))`
	args := []any{filter.Project, filter.Kind, limit + 1, beforeAt, beforeID}
	if filter.Task != "" || filter.Execution != "" {
		where += ` AND d.kind IN('output','run-snapshot') AND regexp_replace(d.source_id,'~[0-9]+$','') IN (
			SELECT ` + ExecutionRunID + ` FROM execution_requests e` + ExecutionRunJoins + `
			LEFT JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
			WHERE ($6='' OR t.name=$6) AND ($7='' OR e.id=$7 OR g.leader_execution_id=$7))`
		args = append(args, filter.Task, filter.Execution)
	}
	out := []DataObject{}
	err := dbtx.EachRow(ctx, s.db, `WITH page AS (SELECT d.id FROM data_objects d JOIN executors x ON x.id=d.executor_id LEFT JOIN coordination_scopes p ON p.id=d.project_scope_id
		`+where+` ORDER BY d.created_at DESC,d.id DESC LIMIT $3)
		SELECT d.id,d.kind,d.name,p.external_key,x.node_id,d.store_id,d.source_id,d.source_path,d.state,d.source_state,d.source_reason,d.delete_source,d.lifecycle,
			d.regenerated_as,d.regeneration_problem,d.files,d.content_bytes,d.pack_bytes,d.created_at,d.packed_at,d.pack_problem,
			(SELECT COUNT(*) FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL),
			(SELECT c.path FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL ORDER BY c.store_id LIMIT 1),
			(SELECT t.name FROM orchestration_task_executions te JOIN orchestration_tasks t ON t.task_scope_id=te.task_scope_id
				WHERE d.kind IN('output','run-snapshot') AND te.execution_id=regexp_replace(regexp_replace(d.source_id,'~[0-9]+$',''),'-rank[0-9]+$','') LIMIT 1),
			(SELECT string_agg(b.id,', ' ORDER BY b.id) FROM data_objects b WHERE b.regenerated_as=d.id)
		FROM page JOIN data_objects d ON d.id=page.id JOIN executors x ON x.id=d.executor_id LEFT JOIN coordination_scopes p ON p.id=d.project_scope_id
		ORDER BY d.created_at DESC,d.id DESC`, args, func(rows *sql.Rows) error {
		var o DataObject
		var name, project, reason, packedAt, copyPath, again, problem, packProblem, task, from sql.NullString
		var files, content, pack sql.NullInt64
		if err := rows.Scan(&o.ID, &o.Kind, &name, &project, &o.Node, &o.StoreID, &o.SourceID, &o.SourcePath, &o.State, &o.SourceState, &reason, &o.DeleteSource, &o.Lifecycle,
			&again, &problem, &files, &content, &pack, &o.CreatedAt, &packedAt, &packProblem, &o.Copies, &copyPath, &task, &from); err != nil {
			return err
		}
		o.PackProblem, o.Task, o.RegeneratedFrom = stringPtr(packProblem), stringPtr(task), stringPtr(from)
		o.Name, o.Project, o.SourceReason, o.PackedAt, o.CopyPath = stringPtr(name), stringPtr(project), stringPtr(reason), stringPtr(packedAt), stringPtr(copyPath)
		o.Files, o.ContentBytes, o.PackBytes = int64Ptr(files), int64Ptr(content), int64Ptr(pack)
		o.RegeneratedAs, o.RegenerationProblem = stringPtr(again), stringPtr(problem)
		out = append(out, o)
		return nil
	})
	if err != nil || len(out) <= limit {
		return out, "", err
	}
	out = out[:limit]
	last := out[limit-1]
	return out, listCursor(last.CreatedAt, last.ID), nil
}

func stringPtr(v sql.NullString) *string {
	if !v.Valid {
		return nil
	}
	return &v.String
}

func int64Ptr(v sql.NullInt64) *int64 {
	if !v.Valid {
		return nil
	}
	return &v.Int64
}
