package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"kairo/internal/store/data"
)

const (
	controlSnapshotPrefix = "snapshot-"
	controlSourcesPrefix  = "sources-"
)

const (
	ControlPartSnapshot = "snapshot"
	ControlPartSources  = "sources"
)

const keptSourcesSQL = `SELECT r.source_id FROM control_source_runs r JOIN execution_requests e ON e.id=r.execution_id
	WHERE e.state<>'terminal' OR (EXISTS(SELECT 1 FROM attempts a WHERE a.execution_id=e.id AND a.exit_code=0)
		AND EXISTS(SELECT 1 FROM data_objects d WHERE d.kind='output' AND d.source_id=e.id AND d.dropped_at IS NULL AND d.state IN('packing','packed')))`

func unkeptSourcesTx(ctx context.Context, q queryer) ([]string, error) {
	return unkeptSourcesBeforeTx(ctx, q, "")
}

func unkeptSourcesBeforeTx(ctx context.Context, q queryer, before string) ([]string, error) {
	var out []string
	err := eachRow(ctx, q, `SELECT id FROM source_snapshots WHERE pruned_at IS NULL AND id NOT IN(`+keptSourcesSQL+`)
		AND ($1='' OR created_at::timestamptz<$1::timestamptz) ORDER BY created_at,id`, []any{before}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		out = append(out, id)
		return nil
	})
	return out, err
}

func (s *Store) ControlPartOf(ctx context.Context, attemptID string) (part, executionID string, err error) {
	var task string
	err = s.db.QueryRowContext(ctx, `SELECT e.id,COALESCE(t.external_key,'') FROM attempts a JOIN execution_requests e ON e.id=a.execution_id
		LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id WHERE a.id=$1`, attemptID).Scan(&executionID, &task)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", ErrNotFound
	}
	if err != nil {
		return "", "", err
	}
	if strings.HasPrefix(task, controlSourcesPrefix) {
		return ControlPartSources, executionID, nil
	}
	return ControlPartSnapshot, executionID, nil
}

func (s *Store) ControlSourcesToCarry(ctx context.Context, executionID string) ([]string, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var mine []string
	if err := eachRow(ctx, tx, `SELECT source_id FROM control_source_runs WHERE execution_id=$1 ORDER BY source_id`, []any{executionID}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		mine = append(mine, id)
		return nil
	}); err != nil {
		return nil, err
	}
	if len(mine) > 0 {
		return mine, tx.Commit()
	}
	ids, err := unkeptSourcesTx(ctx, tx)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, `INSERT INTO control_source_runs(execution_id,source_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, executionID, id); err != nil {
			return nil, err
		}
	}
	return ids, tx.Commit()
}

func (s *Store) ControlSourcesTask(ctx context.Context, at time.Time, every time.Duration) (string, error) {
	if every <= 0 {
		return "", errors.New("a control snapshot interval must be positive")
	}
	tx, err := s.beginRead(ctx)
	if err != nil {
		return "", err
	}
	unkept, err := unkeptSourcesTx(ctx, tx)
	if err != nil || len(unkept) == 0 {
		tx.Rollback()
		return "", err
	}
	var running bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM orchestration_tasks t JOIN coordination_scopes p ON p.id=t.project_scope_id
		WHERE p.kind='project' AND p.external_key=$1 AND starts_with(t.name,$2) AND t.state IN('pending','running'))`, ControlProject, controlSourcesPrefix).Scan(&running)
	tx.Rollback()
	if err != nil || running {
		return "", err
	}
	return s.declareControlTask(ctx, controlSourcesPrefix+at.UTC().Truncate(every).Format("20060102T1504Z"))
}

const (
	controlKeepHourly = 24 * time.Hour
	controlKeepDaily  = 14 * 24 * time.Hour
)

func controlKept(created map[string]time.Time, now time.Time) map[string]bool {
	ids := make([]string, 0, len(created))
	for id := range created {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		if !created[ids[i]].Equal(created[ids[j]]) {
			return created[ids[i]].After(created[ids[j]])
		}
		return ids[i] > ids[j]
	})
	keep := map[string]bool{}
	days, weeks := map[string]bool{}, map[string]bool{}
	for i, id := range ids {
		t := created[id]
		age := now.Sub(t)
		switch {
		case i == 0 || age < controlKeepHourly:
			keep[id] = true
		case age < controlKeepDaily:
			day := t.UTC().Format("2006-01-02")
			if !days[day] {
				days[day], keep[id] = true, true
			}
		default:
			year, week := t.UTC().ISOWeek()
			key := fmt.Sprintf("%d-%02d", year, week)
			if !weeks[key] {
				weeks[key], keep[id] = true, true
			}
		}
	}
	return keep
}

func (s *Store) ThinControlSnapshots(ctx context.Context, now time.Time) ([]data.DroppedObject, error) {
	var lastWithCode sql.NullString
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(d.created_at) FROM data_objects d JOIN coordination_scopes p ON p.id=d.project_scope_id
		JOIN execution_requests e ON e.id=d.source_id JOIN coordination_scopes t ON t.id=e.task_scope_id
		WHERE p.kind='project' AND p.external_key=$1 AND d.kind='output' AND d.dropped_at IS NULL AND starts_with(t.external_key,$2)
		AND NOT EXISTS(SELECT 1 FROM control_dumps c WHERE c.execution_id=e.id) AND `+fmt.Sprintf(controlRunSucceededSQL, "e.id"), ControlProject, controlSnapshotPrefix).Scan(&lastWithCode); err != nil {
		return nil, err
	}
	if lastWithCode.Valid {
		unkept, err := unkeptSourcesBeforeTx(ctx, s.db, lastWithCode.String)
		if err != nil || len(unkept) > 0 {
			return nil, err
		}
	}
	created := map[string]time.Time{}
	runOf, baseOf, objectOf := map[string]string{}, map[string]string{}, map[string]string{}
	err := eachRow(ctx, s.db, `SELECT d.id,d.created_at,e.id,COALESCE(c.base_execution_id,'') FROM data_objects d JOIN coordination_scopes p ON p.id=d.project_scope_id
		JOIN execution_requests e ON e.id=d.source_id JOIN coordination_scopes t ON t.id=e.task_scope_id
		LEFT JOIN control_dumps c ON c.execution_id=e.id
		WHERE p.kind='project' AND p.external_key=$1 AND d.kind='output' AND d.dropped_at IS NULL AND d.state='packed' AND starts_with(t.external_key,$2)
		AND `+fmt.Sprintf(controlRunSucceededSQL, "e.id"),
		[]any{ControlProject, controlSnapshotPrefix}, func(rows *sql.Rows) error {
			var id, at, run, base string
			if err := rows.Scan(&id, &at, &run, &base); err != nil {
				return err
			}
			runOf[id], objectOf[run] = run, id
			if base != "" {
				baseOf[id] = base
			}
			t, err := time.Parse(time.RFC3339Nano, at)
			if err != nil {
				return fmt.Errorf("object %s: created %q: %w", id, at, err)
			}
			created[id] = t
			return nil
		})
	if err != nil {
		return nil, err
	}
	keep := controlKept(created, now)
	for id := range keep {
		if base, ok := baseOf[id]; ok {
			if object, ok := objectOf[base]; ok {
				keep[object] = true
			}
		}
	}
	var drop []string
	for id := range created {
		if !keep[id] {
			drop = append(drop, id)
		}
	}
	if len(drop) == 0 {
		return nil, nil
	}
	sort.Strings(drop)
	return s.DropData(ctx, data.DropRequest{Project: ControlProject, Objects: drop, Reason: "control snapshot thinned (README: Kairo keeps itself)", Confirm: true}, "kairo")
}
