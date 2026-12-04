package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"kairo/internal/id"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

func (s *Store) ProtectCheckpoint(ctx context.Context, attemptID, ref string) (string, error) {
	if !NodePath(ref) {
		return "", nil
	}
	var node, project, task string
	var image sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT x.node_id,p.external_key,COALESCE(t.name,e.id),e.image_ref FROM attempts a JOIN executors x ON x.id=a.executor_id
		JOIN execution_requests e ON e.id=a.execution_id JOIN coordination_scopes p ON p.id=e.project_scope_id
		LEFT JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id WHERE a.id=$1`, attemptID).Scan(&node, &project, &task, &image)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w: attempt %s", dbtx.ErrNotFound, attemptID)
	}
	if err != nil {
		return "", err
	}
	if image.Valid {
		return "", nil
	}
	var existing string
	err = s.db.QueryRowContext(ctx, `SELECT d.id FROM data_objects d JOIN executors x ON x.id=d.executor_id
		WHERE d.kind='import' AND x.node_id=$1 AND d.source_path=$2 AND d.state<>'abandoned' ORDER BY d.created_at LIMIT 1`, node, ref).Scan(&existing)
	if err == nil {
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	declared, err := DeclaredStores(ctx, s.db)
	if err != nil {
		return "", err
	}
	for _, d := range declared {
		if d.Node == node && machine.PathUnder(ref, d.Root) {
			return "", nil
		}
	}
	objects, err := s.ImportData(ctx, ImportRequest{Project: project, Node: node, Paths: []string{ref}, Name: CheckpointName(task, ref)})
	if err != nil {
		return "", err
	}
	return objects[0].ObjectID, nil
}

func NodePath(ref string) bool {
	if len(ref) >= 3 && ref[1] == ':' && (ref[2] == '\\' || ref[2] == '/') {
		c := ref[0] | 0x20
		return c >= 'a' && c <= 'z'
	}
	return strings.HasPrefix(ref, "/") && !strings.HasPrefix(ref, "//")
}

func CheckpointName(task, ref string) string {
	base := ref[strings.LastIndexAny(strings.TrimRight(ref, `/\`), `/\`)+1:]
	base = strings.TrimRight(base, `/\`)
	name := "checkpoints/" + task + "/" + base
	if len(name) > 200 {
		name = "checkpoints/" + base
	}
	if len(name) > 200 {
		name = name[:200]
	}
	return name
}

func (s *Store) RequestDueCheckpoints(ctx context.Context, every time.Duration) ([]string, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	now := time.Now().UTC()
	type target struct {
		executionID, attemptID, leaseID, projectID string
		epoch                                      int64
		started, interval                          string
		last                                       sql.NullTime
		every                                      time.Duration
	}
	var targets []target
	err = dbtx.EachRow(ctx, tx, `SELECT e.id,a.id,l.id,e.project_scope_id,a.coordination_epoch,a.started_at,
		(SELECT MAX(c.created_at::timestamptz) FROM commands c WHERE c.attempt_id=a.id AND c.kind='checkpoint'),
		COALESCE(t.execution_template_json::jsonb->>'checkpoint_interval','') FROM execution_requests e
		JOIN attempts a ON a.execution_id=e.id AND a.state='running'
		JOIN leases l ON l.attempt_id=a.id AND l.state='active'
		LEFT JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id
		WHERE e.state='started' AND e.checkpointable AND a.started_at IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM commands c WHERE c.attempt_id=a.id AND c.state IN('pending','accepted','checkpointing'))
		AND EXISTS (SELECT 1 FROM commands pc JOIN execution_requests pe ON pe.id=pc.execution_id
			WHERE pe.project_scope_id=e.project_scope_id AND pc.state='checkpointed'
			AND pc.payload_json ~ '"continuation_ref" *: *"([A-Za-z]:(/|\\\\)|/[^/])')
		ORDER BY a.started_at,a.id`, nil, func(rows *sql.Rows) error {
		var t target
		if err := rows.Scan(&t.executionID, &t.attemptID, &t.leaseID, &t.projectID, &t.epoch, &t.started, &t.last, &t.interval); err != nil {
			return err
		}
		t.every = every
		if d, err := time.ParseDuration(t.interval); err == nil && d > 0 {
			t.every = d
		}
		if t.every <= 0 {
			return nil
		}
		cutoff := now.Add(-t.every)
		started, err := time.Parse(time.RFC3339Nano, t.started)
		if err != nil || !started.Before(cutoff) || t.last.Valid && !t.last.Time.Before(cutoff) {
			return nil
		}
		targets = append(targets, t)
		return nil
	})
	if err != nil {
		return nil, err
	}
	var commands []string
	for _, t := range targets {
		commandID, stamp := id.New("cmd"), dbtx.Now()
		reason := fmt.Sprintf("Kairo keeps running work: no checkpoint for %s", t.every)
		if _, err = tx.ExecContext(ctx, `INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'checkpoint','data_protection',$6,'pending',$7,$8)`,
			commandID, t.executionID, t.attemptID, t.leaseID, t.epoch, reason, stamp, stamp); err != nil {
			return nil, err
		}
		if err = dbtx.AppendEvent(ctx, tx, "checkpoint_requested", &t.projectID, "command", commandID, &t.epoch, map[string]any{"execution_id": t.executionID, "attempt_id": t.attemptID, "lease_id": t.leaseID, "actor": "kairo", "origin": "data_protection"}); err != nil {
			return nil, err
		}
		commands = append(commands, commandID)
	}
	if len(commands) == 0 {
		return nil, nil
	}
	return commands, tx.Commit()
}
