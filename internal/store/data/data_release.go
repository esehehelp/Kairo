package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const ReleasedPrefix = "released by "

type ReleaseRequest struct {
	Objects []string `json:"objects,omitempty"`
	All     bool     `json:"all,omitempty"`
	Confirm bool     `json:"confirm,omitempty"`
}

type ReleasedSource struct {
	ObjectID string `json:"object_id"`
	Kind     string `json:"kind"`
	SourceID string `json:"source_id"`
	StoreID  string `json:"store_id"`
	Path     string `json:"path"`
	Bytes    int64  `json:"bytes"`
	Kept     string `json:"kept"`
	Released bool   `json:"released,omitempty"`
	Gone     bool   `json:"gone,omitempty"`
	Refused  string `json:"refused,omitempty"`
}

var ErrReleaseRefused = errors.New("source not released")

func (s *Store) ReleaseSources(ctx context.Context, req ReleaseRequest, actor string) ([]ReleasedSource, error) {
	if len(req.Objects) == 0 && !req.All {
		return nil, fmt.Errorf("%w: name the objects, or all", ErrReleaseRefused)
	}
	if actor == "" {
		actor = "an operator"
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	type row struct {
		ReleasedSource
		root, state, sourceState, nodeID string
		createdAt                        string
		executorEnabled, nodeEnabled     bool
		deleteSource                     bool
		projectID                        sql.NullString
	}
	var rows []row
	query := `SELECT d.id,d.kind,d.source_id,d.store_id,d.root,d.source_path,COALESCE(d.content_bytes,0),COALESCE(d.source_reason,''),d.state,d.source_state,
		COALESCE(x.node_id,''),COALESCE(x.enabled,false),COALESCE(n.enabled,false),d.project_scope_id,d.delete_source,d.created_at
		FROM data_objects d LEFT JOIN executors x ON x.id=d.executor_id LEFT JOIN nodes n ON n.id=x.node_id`
	args := []any{}
	if req.All {
		query += ` WHERE d.source_state='kept' AND d.state='packed' AND (d.kind IN('output','scratch') OR d.kind='import' AND d.delete_source)`
	} else {
		query += ` WHERE d.id=ANY($1::text[])`
		args = append(args, req.Objects)
	}
	err = dbtx.EachRow(ctx, tx, query+` ORDER BY d.store_id,d.id FOR UPDATE OF d`, args, func(r *sql.Rows) error {
		var x row
		if err := r.Scan(&x.ObjectID, &x.Kind, &x.SourceID, &x.StoreID, &x.root, &x.Path, &x.Bytes, &x.Kept, &x.state, &x.sourceState,
			&x.nodeID, &x.executorEnabled, &x.nodeEnabled, &x.projectID, &x.deleteSource, &x.createdAt); err != nil {
			return err
		}
		rows = append(rows, x)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !req.All && len(rows) != len(uniqueStrings(req.Objects)) {
		found := map[string]bool{}
		for _, x := range rows {
			found[x.ObjectID] = true
		}
		for _, id := range req.Objects {
			if !found[id] {
				return nil, fmt.Errorf("%w: no object %s", ErrReleaseRefused, id)
			}
		}
	}
	t := dbtx.Now()
	out := make([]ReleasedSource, 0, len(rows))
	handOver := map[string]bool{}
	for _, x := range rows {
		r := x.ReleasedSource
		good, err := goodCopyTx(ctx, tx, declared, x.ObjectID)
		if err != nil {
			return nil, err
		}
		why := sourceOwnership(declared, x.Kind, x.nodeID, x.StoreID, x.root, x.Path, x.SourceID)
		switch {
		case x.Kind == ObjectImport && !x.deleteSource:
			r.Refused = "an import's directory is its owner's unless it was imported with --delete-source"
		case x.Kind != ObjectOutput && x.Kind != ObjectScratch && x.Kind != ObjectImport:
			r.Refused = "only a run's output directory, a scratch or a directory imported with --delete-source is released"
		case x.state != "packed" || x.sourceState != SourceKept:
			r.Refused = fmt.Sprintf("its source is %s, not kept", x.sourceState)
		case !good:
			r.Refused = "it has no good copy on a durable store as declared"
		case why != "" && x.nodeEnabled:
			r.Refused = why + ", and its node is not retired: declare the store again, or retire the node"
		case why != "":
			r.Gone = true
		default:
			r.Released = true
		}
		if r.Released && x.Kind == ObjectImport {
			newer, err := newerImportOverTx(ctx, tx, x.nodeID, x.ObjectID, x.createdAt, x.Path)
			if err != nil {
				return nil, err
			}
			if newer != "" {
				r.Released, r.Refused = false, newer
			}
		}
		out = append(out, r)
		if !req.Confirm || r.Refused != "" {
			continue
		}
		reason := ReleasedPrefix + actor + " (kept: " + strings.TrimPrefix(x.Kept, "not deleted: ") + ")"
		var project *string
		if x.projectID.Valid {
			project = &x.projectID.String
		}
		if r.Gone {
			if err := checkTransition(recSource, SourceKept, SourceDeleted); err != nil {
				return nil, err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET source_state='deleted',source_reason=$1,source_deleted_at=$2,updated_at=$2 WHERE id=$3`, reason+"; its node is retired", t, x.ObjectID); err != nil {
				return nil, err
			}
			switch x.Kind {
			case ObjectScratch:
				if err := checkRowsTransitionTx(ctx, tx, recScratch, "attempt_scratch", "attempt_id=$1", "deleted", x.SourceID); err != nil {
					return nil, err
				}
				_, err = tx.ExecContext(ctx, `UPDATE attempt_scratch SET state='deleted',bytes=0,reason=COALESCE(reason,'')||'; released: its node is retired',updated_at=$1 WHERE attempt_id=$2`, t, x.SourceID)
			case ObjectOutput:
				if err := checkRowsTransitionTx(ctx, tx, recRunOutput, "run_outputs", "run_id=$1 AND store_id=$2", "deleted", x.SourceID, x.StoreID); err != nil {
					return nil, err
				}
				_, err = tx.ExecContext(ctx, `UPDATE run_outputs SET state='deleted',bytes=0,updated_at=$1 WHERE run_id=$2 AND store_id=$3`, t, x.SourceID, x.StoreID)
			}
			if err != nil {
				return nil, err
			}
			if err = dbtx.AppendEvent(ctx, tx, "source_released", project, "object", x.ObjectID, nil, map[string]any{"kind": x.Kind, "source_id": x.SourceID, "store_id": x.StoreID, "path": x.Path, "actor": actor, "gone": true}); err != nil {
				return nil, err
			}
			continue
		}
		if err := checkTransition(recSource, SourceKept, SourcePresent); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET source_state='present',source_reason=$1,updated_at=$2 WHERE id=$3`, reason, t, x.ObjectID); err != nil {
			return nil, err
		}
		if err = dbtx.AppendEvent(ctx, tx, "source_released", project, "object", x.ObjectID, nil, map[string]any{"kind": x.Kind, "source_id": x.SourceID, "store_id": x.StoreID, "path": x.Path, "actor": actor}); err != nil {
			return nil, err
		}
		if !x.executorEnabled && x.nodeID != "" {
			handOver[x.nodeID] = true
		}
	}
	for nodeID := range handOver {
		if _, err := HandOverRetiredDataTx(ctx, tx, nodeID); err != nil {
			return nil, err
		}
	}
	if !req.Confirm {
		return out, nil
	}
	return out, tx.Commit()
}

func newerImportOverTx(ctx context.Context, tx *sql.Tx, nodeID, objectID, createdAt, dir string) (string, error) {
	var refused string
	err := dbtx.EachRow(ctx, tx, `SELECT d.id,d.source_path FROM data_objects d JOIN executors x ON x.id=d.executor_id
		WHERE d.kind='import' AND x.node_id=$1 AND d.id<>$2 AND d.created_at>=$3 AND d.source_state NOT IN('deleted','evicted')
		ORDER BY d.created_at,d.id`, []any{nodeID, objectID, createdAt}, func(r *sql.Rows) error {
		var id, other string
		if err := r.Scan(&id, &other); err != nil {
			return err
		}
		if refused == "" && machine.RootsOverlap(dir, other) {
			refused = fmt.Sprintf("%s was imported again since as %s (%s): the directory is that import's now", dir, id, other)
		}
		return nil
	})
	return refused, err
}

func uniqueStrings(ids []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}
