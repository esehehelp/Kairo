package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"kairo/internal/loader"
	"kairo/internal/store/dbtx"
)

type AttemptStream struct {
	Stream     string        `json:"stream"`
	Status     loader.Status `json:"status"`
	ObservedAt string        `json:"observed_at,omitempty"`
}

const maxStreamRanks = 4096

func (s *Store) RecordAttemptStreams(ctx context.Context, attemptID string, streams []AttemptStream) error {
	read, err := s.beginRead(ctx)
	if err != nil {
		return err
	}
	rises, err := s.recordAttemptStreamsTx(ctx, read, attemptID, streams, false, false)
	read.Rollback()
	if err != nil {
		return err
	}
	var tx *sql.Tx
	if rises {
		tx, err = s.beginWrite(ctx)
	} else {
		tx, err = s.beginUnlockedWrite(ctx)
	}
	if err != nil {
		return err
	}
	defer tx.Rollback()
	risen, err := s.recordAttemptStreamsTx(ctx, tx, attemptID, streams, true, rises)
	if err != nil {
		return err
	}
	if risen && !rises {
		tx.Rollback()
		if tx, err = s.beginWrite(ctx); err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err = s.recordAttemptStreamsTx(ctx, tx, attemptID, streams, true, true); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) recordAttemptStreamsTx(ctx context.Context, tx *sql.Tx, attemptID string, streams []AttemptStream, write, events bool) (bool, error) {
	rises := false
	var executionID, projectID string
	if err := tx.QueryRowContext(ctx, `SELECT a.execution_id,e.project_scope_id FROM attempts a JOIN execution_requests e ON e.id=a.execution_id WHERE a.id=$1`, attemptID).Scan(&executionID, &projectID); err == sql.ErrNoRows {
		return false, dbtx.ErrNotFound
	} else if err != nil {
		return false, err
	}
	decls, err := ExecutionStreamsTx(ctx, tx, executionID)
	if err != nil {
		return false, err
	}
	declared := map[string]bool{}
	for _, d := range decls {
		declared[d.Name] = true
	}
	if write {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1,hashtext($2))`, streamReportLock, attemptID); err != nil {
			return false, err
		}
	}
	streams = slices.SortedFunc(slices.Values(streams), func(a, b AttemptStream) int { return strings.Compare(a.Stream, b.Stream) })
	at := dbtx.Now()
	for _, st := range streams {
		if !declared[st.Stream] {
			return false, fmt.Errorf("%w: attempt %s reads no stream %q", ErrStreamReportRefused, attemptID, st.Stream)
		}
		if len(st.Status.Ranks) > maxStreamRanks || st.Status.World < 0 || st.Status.World > maxStreamRanks {
			return false, fmt.Errorf("%w: stream %q of %d ranks", ErrStreamReportRefused, st.Stream, len(st.Status.Ranks))
		}
		body, err := json.Marshal(st.Status)
		if err != nil {
			return false, err
		}
		var before loader.Status
		var prev string
		lock := ""
		if write {
			lock = " FOR UPDATE"
		}
		err = tx.QueryRowContext(ctx, `SELECT status_json FROM attempt_streams WHERE attempt_id=$1 AND stream=$2`+lock, attemptID, st.Stream).Scan(&prev)
		if err != nil && err != sql.ErrNoRows {
			return false, err
		}
		if err == nil {
			_ = json.Unmarshal([]byte(prev), &before)
		}
		was, now := SourceEpochs(before), SourceEpochs(st.Status)
		if behind(now, was) {
			continue
		}
		for _, source := range slices.Sorted(maps.Keys(now)) {
			epoch := now[source]
			if epoch < 1 || epoch <= was[source] {
				continue
			}
			if rises = true; !events {
				continue
			}
			if err := dbtx.AppendEvent(ctx, tx, "stream_epoch", &projectID, "attempt", attemptID, nil, map[string]any{"execution_id": executionID, "stream": st.Stream, "source": source, "epoch": epoch}); err != nil {
				return false, err
			}
		}
		if !write {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO attempt_streams(attempt_id,stream,status_json,observed_at) VALUES($1,$2,$3,$4)
			ON CONFLICT(attempt_id,stream) DO UPDATE SET status_json=excluded.status_json,observed_at=excluded.observed_at`, attemptID, st.Stream, string(body), at); err != nil {
			return false, err
		}
	}
	return rises, nil
}

const streamReportLock = 140

func behind(now, was map[string]int64) bool {
	for source, epoch := range now {
		if e, ok := was[source]; ok && epoch < e {
			return true
		}
	}
	return false
}

func SourceEpochs(st loader.Status) map[string]int64 {
	out := map[string]int64{}
	for _, r := range st.Ranks {
		for _, at := range r.Reading {
			if e, ok := out[at.Source]; !ok || at.Epoch > e {
				out[at.Source] = at.Epoch
			}
		}
	}
	return out
}

func (s *Store) TaskAttemptStreams(ctx context.Context, taskScopeID string) (map[string][]AttemptStream, error) {
	out := map[string][]AttemptStream{}
	err := dbtx.EachRow(ctx, s.db, `SELECT s.attempt_id,s.stream,s.status_json,s.observed_at FROM attempt_streams s JOIN attempts a ON a.id=s.attempt_id
		JOIN orchestration_task_executions te ON te.execution_id=a.execution_id WHERE te.task_scope_id=$1 ORDER BY s.attempt_id,s.stream`, []any{taskScopeID}, func(rows *sql.Rows) error {
		var attemptID, body string
		var st AttemptStream
		if err := rows.Scan(&attemptID, &st.Stream, &body, &st.ObservedAt); err != nil {
			return err
		}
		if json.Unmarshal([]byte(body), &st.Status) != nil {
			return nil
		}
		out[attemptID] = append(out[attemptID], st)
		return nil
	})
	return out, err
}
