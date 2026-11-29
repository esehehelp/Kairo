package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path"
	"strings"
	"unicode"

	"kairo/internal/id"
	"kairo/internal/machine"
)

// Existing data comes under Kairo by being imported (kairo data import): a
// directory on a node, outside every store of the node, becomes a data
// object of kind import (source_id the object itself, source_path the
// directory). It is packed by an executor of the node on
// a volatile store it serves: the one on the directory's filesystem (the
// store whose declared filesystem holds the path, the longest such), else
// the first by id; into
// <root>/packs/<object id>.tar.zst as an output directory is packed, the
// directory reached through handles; it is then copied to a durable store
// and read back like every object. The directory is not Kairo's: it is only
// read, and deleted only when the import asked for it (delete_source), once
// a good copy exists, under the rules of every deletion (deletions.go): each
// regular file there must be in the pack with the size and mtime it was
// packed with and nothing else may be there but directories, else it is
// kept, and the executor deletes it only on the filesystem of the store the
// pack was made on (never a durable store's). An import without
// delete_source keeps the directory: once copied its pack goes and the
// source is settled kept.

// ObjectImport is the kind of an imported directory's object.
const ObjectImport = "import"

// ImportRequest asks for directories of a node to be imported into a
// project: each path becomes one object, named Name (with several paths,
// Name/<the directory's last component>; without Name, that component).
type ImportRequest struct {
	Project      string   `json:"project"`
	Node         string   `json:"node"`
	Paths        []string `json:"paths"`
	Name         string   `json:"name,omitempty"`
	DeleteSource bool     `json:"delete_source,omitempty"`
	// RegenerableBy: the directories are made by this task of the project
	// (declared regenerable): they are temporal data (temporal.go), not
	// copied to a durable store, made again by that task when needed.
	RegenerableBy string `json:"regenerable_by,omitempty"`
}

// ImportedObject is an object an import made: the directory, its name, the
// store it is packed on and the executor that packs it.
type ImportedObject struct {
	ObjectID   string `json:"object_id"`
	Name       string `json:"name"`
	Path       string `json:"path"`
	StoreID    string `json:"store_id"`
	ExecutorID string `json:"executor_id"`
}

// ErrImportRefused: an import that cannot be made as asked.
var ErrImportRefused = errors.New("import refused")

// maxImportPaths bounds the directories of one import.
const maxImportPaths = 1000

// checkDataName checks an object name: 1 to 200 characters, no control
// character, no space at either end.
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

// importOwnership says why an imported directory is no longer to be packed
// or deleted as ordered ("" while it is): the store its pack is made on is
// still declared volatile on the node at the root, and the directory is
// inside no store of the node and holds none, but for a durable store's
// intake (intakeOf): what is put there is imported, and removed once copied,
// inside the durable store, where nothing else deletes it meanwhile.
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

// IntakeDir is the directory of a durable store's root an import may name
// paths under (README: Data stores, intake).
const IntakeDir = "intake"

// intakeOf is the intake of the store at root.
func intakeOf(root string) string {
	return strings.TrimRight(root, `/\`) + "/" + IntakeDir
}

// inIntake: dir is strictly inside the intake of durable store s, not being
// moved.
func inIntake(s machine.Store, dir string) bool {
	in := intakeOf(s.Root)
	return s.Class == machine.StoreDurable && s.MovedFrom == "" && machine.PathUnder(dir, in) && machine.StoreRootKey(dir) != machine.StoreRootKey(in)
}

// driveOf is the drive letter of a drive path ("" for a POSIX one), folded.
func driveOf(p string) string {
	if len(p) >= 2 && p[1] == ':' {
		return strings.ToLower(p[:1])
	}
	return ""
}

// ImportData orders the directories of an import packed: each must be
// absolute in the namespace of the node's packing store (a drive path on a
// Windows store, a POSIX path on a Linux one), outside every store of the
// node and holding none, and not inside or around a directory being
// imported now (packed, or copied and its directory not yet deleted or
// kept). With DeleteSource a drive path must be on the packing store's
// drive (on Linux the executor checks the filesystem).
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
	declared, err := declaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	// the packing store and its executor: the stores an executor of the
	// node packs on, by id, with that executor (none being moved)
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
	// packerOf is the store a directory is packed on: the one on its
	// filesystem while it has room (its free bytes over its reserve), else
	// the one with the most room, the first by id among equals (issue #53: a
	// directory on a drive with no store went to the first by id, which had
	// none)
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
			return *own // none has room: it waits where it is, and moves once one has
		}
		return best
	}
	// directories being imported on the node now
	type importing struct {
		objectID, dir, project, name, storeID, executorID, sourceState string
		deleteSource                                                   bool
	}
	var busy []importing
	err = eachRow(ctx, tx, `SELECT d.id,d.source_path,COALESCE(d.project_scope_id,''),COALESCE(d.name,''),d.store_id,d.executor_id,d.source_state,d.delete_source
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
	out := make([]ImportedObject, 0, len(req.Paths))
	t := now()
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
			// The same directory, imported by the project without
			// delete_source and not settled yet: asked again with it, that
			// import now deletes it once copied (nothing is packed again).
			if req.DeleteSource && !b.deleteSource && b.sourceState == "present" && b.project == projectID &&
				machine.StoreRootKey(dir) == machine.StoreRootKey(b.dir) {
				if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET delete_source=TRUE,updated_at=$1 WHERE id=$2 AND source_state='present'`, t, b.objectID); err != nil {
					return nil, err
				}
				if err = appendCoordinationEventTx(ctx, tx, "import_delete_source", &projectID, "object", b.objectID, nil, map[string]any{"path": b.dir}); err != nil {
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
		if err = appendCoordinationEventTx(ctx, tx, "import_ordered", &projectID, "object", objectID, nil, map[string]any{"node": req.Node, "path": dir, "name": name,
			"store_id": packStore.ID, "executor_id": packExecutor, "delete_source": req.DeleteSource}); err != nil {
			return nil, err
		}
		busy = append(busy, importing{objectID: objectID, dir: dir, project: projectID, name: name, storeID: packStore.ID, executorID: packExecutor, sourceState: "present", deleteSource: req.DeleteSource})
		out = append(out, ImportedObject{ObjectID: objectID, Name: name, Path: dir, StoreID: packStore.ID, ExecutorID: packExecutor})
	}
	return out, tx.Commit()
}

// DataObject is a data object as kairo data list shows it: what it was made
// from (a run's output directory, a kept scratch, an imported directory),
// its pack, its verified copies and what became of its source.
type DataObject struct {
	ID           string  `json:"id"`
	Kind         string  `json:"kind"`
	Name         *string `json:"name,omitempty"`
	Project      *string `json:"project,omitempty"`
	Node         string  `json:"node"`
	StoreID      string  `json:"store_id"`
	SourceID     string  `json:"source_id"`
	SourcePath   string  `json:"source_path"`
	State        string  `json:"state"`
	SourceState  string  `json:"source_state"`
	SourceReason *string `json:"source_reason,omitempty"`
	DeleteSource bool    `json:"delete_source"`
	Lifecycle    string  `json:"lifecycle"`
	// RegeneratedAs: the object made again that stands for this one;
	// RegenerationProblem: how what was made again differs (regenerate.go).
	RegeneratedAs       *string `json:"regenerated_as,omitempty"`
	RegenerationProblem *string `json:"regeneration_problem,omitempty"`
	// PackProblem: why it is not packed yet, as the executor to pack it
	// last said (issue #53).
	PackProblem *string `json:"pack_problem,omitempty"`
	Files               *int64  `json:"files,omitempty"`
	ContentBytes        *int64  `json:"content_bytes,omitempty"`
	PackBytes           *int64  `json:"pack_bytes,omitempty"`
	Copies              int     `json:"copies"`
	CopyPath            *string `json:"copy_path,omitempty"`
	CreatedAt           string  `json:"created_at"`
	PackedAt            *string `json:"packed_at,omitempty"`
}

// DataObjectFilter narrows kairo data list. Task and Execution select run
// outputs; Limit is the most objects to return (newest first; 0: 200).
type DataObjectFilter struct {
	Project   string
	Kind      string
	Task      string
	Execution string
	Limit     int
}

// DataObjects lists data objects, newest first.
func (s *Store) DataObjects(ctx context.Context, filter DataObjectFilter) ([]DataObject, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 200
	}
	// (a run's output directory packed to move it is not data Kairo keeps:
	// listed only when asked for by its kind, outputlandings.go)
	where := `WHERE ($1='' OR p.external_key=$1) AND ($2='' AND d.kind<>'output-move' OR d.kind=$2)`
	args := []any{filter.Project, filter.Kind, limit}
	if filter.Task != "" || filter.Execution != "" {
		where += ` AND d.kind='output' AND d.source_id IN (
			SELECT ` + executionRunID + ` FROM execution_requests e` + executionRunJoins + `
			LEFT JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
			WHERE ($4='' OR t.name=$4) AND ($5='' OR e.id=$5 OR g.leader_execution_id=$5))`
		args = append(args, filter.Task, filter.Execution)
	}
	out := []DataObject{}
	err := eachRow(ctx, s.db, `SELECT d.id,d.kind,d.name,p.external_key,x.node_id,d.store_id,d.source_id,d.source_path,d.state,d.source_state,d.source_reason,d.delete_source,d.lifecycle,
			d.regenerated_as,d.regeneration_problem,d.files,d.content_bytes,d.pack_bytes,d.created_at,d.packed_at,d.pack_problem,
			(SELECT COUNT(*) FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL),
			(SELECT c.path FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL ORDER BY c.store_id LIMIT 1)
		FROM data_objects d JOIN executors x ON x.id=d.executor_id LEFT JOIN coordination_scopes p ON p.id=d.project_scope_id
		`+where+` ORDER BY d.created_at DESC,d.id DESC LIMIT $3`, args, func(rows *sql.Rows) error {
		var o DataObject
		var name, project, reason, packedAt, copyPath, again, problem, packProblem sql.NullString
		var files, content, pack sql.NullInt64
		if err := rows.Scan(&o.ID, &o.Kind, &name, &project, &o.Node, &o.StoreID, &o.SourceID, &o.SourcePath, &o.State, &o.SourceState, &reason, &o.DeleteSource, &o.Lifecycle,
			&again, &problem, &files, &content, &pack, &o.CreatedAt, &packedAt, &packProblem, &o.Copies, &copyPath); err != nil {
			return err
		}
		o.PackProblem = stringPtr(packProblem)
		o.Name, o.Project, o.SourceReason, o.PackedAt, o.CopyPath = stringPtr(name), stringPtr(project), stringPtr(reason), stringPtr(packedAt), stringPtr(copyPath)
		o.Files, o.ContentBytes, o.PackBytes = int64Ptr(files), int64Ptr(content), int64Ptr(pack)
		o.RegeneratedAs, o.RegenerationProblem = stringPtr(again), stringPtr(problem)
		out = append(out, o)
		return nil
	})
	return out, err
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
