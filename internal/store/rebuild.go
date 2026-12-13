package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"

	"kairo/internal/orchestration"
	"kairo/internal/sourcesnap"
)

func rebuildKeyTx(ctx context.Context, q queryer, task orchestration.Task, snapshotID, imagePin string) (string, error) {
	if len(task.RebuildWhen) == 0 {
		return "", nil
	}
	var list string
	var pruned bool
	err := q.QueryRowContext(ctx, `SELECT list,pruned_at IS NOT NULL FROM source_snapshots WHERE id=$1`, snapshotID).Scan(&list, &pruned)
	if errors.Is(err, sql.ErrNoRows) || err == nil && pruned {
		return "", fmt.Errorf("task %q: snapshot %s of its source was not sent to the daemon", task.Name, snapshotID)
	}
	if err != nil {
		return "", err
	}
	files, err := sourcesnap.Parse(list)
	if err != nil {
		return "", fmt.Errorf("task %q: snapshot %s: %w", task.Name, snapshotID, err)
	}
	var lines []string
	for _, p := range task.RebuildWhen {
		found := false
		for _, f := range files {
			if f.Path == p || strings.HasPrefix(f.Path, p+"/") {
				lines = append(lines, f.Path+"\t"+f.SHA256)
				found = true
			}
		}
		if !found {
			return "", fmt.Errorf("task %q: rebuild_when %q is no file or directory of its source (snapshot %s)", task.Name, p, snapshotID)
		}
	}
	sort.Strings(lines)
	lines = append(lines, "image\t"+imagePin)
	sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	return hex.EncodeToString(sum[:]), nil
}

func rebuildIfChangedTx(ctx context.Context, tx *sql.Tx, spec orchestration.Validated, task orchestration.Task, taskScopeID string, applied *ApplyResult) error {
	if len(task.RebuildWhen) == 0 {
		return nil
	}
	snapshot := spec.Manifest.Snapshots[task.Execution.Source]
	pin := spec.Manifest.ImagePins[task.Execution.Image]
	key, err := rebuildKeyTx(ctx, tx, task, snapshot, pin)
	if err != nil {
		return err
	}
	var state string
	var stored, oldSnapshot, oldImage sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT state,rebuild_key,source_snapshot_id,image_ref FROM orchestration_tasks WHERE task_scope_id=$1`, taskScopeID).Scan(&state, &stored, &oldSnapshot, &oldImage); err != nil {
		return err
	}
	if stored.String == key {
		return nil
	}
	if !stored.Valid {
		_, err := tx.ExecContext(ctx, `UPDATE orchestration_tasks SET rebuild_key=$1 WHERE task_scope_id=$2`, key, taskScopeID)
		return err
	}
	var live int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_requests WHERE task_scope_id=$1 AND state<>'terminal'`, taskScopeID).Scan(&live); err != nil {
		return err
	}
	if state == "pending" || state == "running" || live > 0 {
		applied.Warnings = append(applied.Warnings, fmt.Sprintf("task %s: what its rebuild_when names changed, but it is %s; apply again once it has ended to run it again", task.Name, state))
		return nil
	}
	var changed []string
	if oldImage.String != pin {
		changed = append(changed, "its image ("+shortPin(oldImage.String)+" to "+shortPin(pin)+")")
	}
	if len(changed) == 0 || oldSnapshot.String != snapshot {
		changed = append([]string{"files it names in source snapshot " + snapshot}, changed...)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE orchestration_tasks SET rebuild_key=$1,source_snapshot_id=$2,image_ref=$3 WHERE task_scope_id=$4`, key, nullable(snapshot), nullable(pin), taskScopeID); err != nil {
		return err
	}
	ordinal, err := markTaskRerunTx(ctx, tx, taskScopeID, "rebuild-"+key[:16], "kairo", nil, snapshot)
	if err != nil {
		return err
	}
	var projectID string
	if err := tx.QueryRowContext(ctx, `SELECT project_scope_id FROM orchestration_tasks WHERE task_scope_id=$1`, taskScopeID).Scan(&projectID); err != nil {
		return err
	}
	applied.Rebuilt = append(applied.Rebuilt, task.Name+": "+strings.Join(changed, " and "))
	return appendCoordinationEventTx(ctx, tx, "task_rebuild_ordered", &projectID, "task", taskScopeID, nil, map[string]any{
		"task": task.Name, "execution_ordinal": ordinal, "rebuild_key": key, "previous_key": stored.String, "source_snapshot_id": snapshot, "image_ref": pin, "changed": changed})
}

func shortPin(pin string) string {
	if pin == "" {
		return "none"
	}
	if i := strings.LastIndex(pin, "@sha256:"); i >= 0 && len(pin) >= i+8+12 {
		return pin[:i] + "@sha256:" + pin[i+8:i+8+12]
	}
	return pin
}

func rebuildReaderWarnings(m orchestration.Manifest) []string {
	byName := map[string]orchestration.Task{}
	for _, t := range m.Tasks {
		byName[t.Name] = t
	}
	var out []string
	for _, t := range m.Tasks {
		for _, in := range t.Execution.Inputs {
			built, ok := byName[in.Task]
			if in.Task == "" || !ok || len(built.RebuildWhen) == 0 {
				continue
			}
			reader, maker := m.ImagePins[t.Execution.Image], m.ImagePins[built.Execution.Image]
			if reader != maker {
				out = append(out, fmt.Sprintf("task %s reads input %s from task %s, which is built in image %s, but runs in image %s: what it built may not work there", t.Name, in.Name, built.Name, pinOrNone(maker), pinOrNone(reader)))
			}
		}
	}
	return out
}

func pinOrNone(pin string) string {
	if pin == "" {
		return "none"
	}
	return pin
}
