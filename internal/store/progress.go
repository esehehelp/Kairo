package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Progress history (README: Progress history): each heartbeat's progress
// replaces the attempt's latest (attempts.progress_json), and is kept in
// attempt_progress too, for good, so that how fast a run went over time, on
// the device it ran on (slow while it compiled, while its owner used the
// machine, while it waited for data, around a preemption), can be read back
// after it ends. A report is kept when ProgressInterval has passed since the
// attempt's last row and its count moved, or ProgressIdleInterval has passed
// whatever it is, or its unit or total changed (a new phase), or it is the
// attempt's first; an empty report is not.

const (
	// ProgressInterval: at most one progress row per attempt this often,
	// unless its unit or total changes.
	ProgressInterval = 30 * time.Second
	// ProgressIdleInterval: a report whose count did not move is kept this
	// often (a run stuck is a fact too).
	ProgressIdleInterval = 5 * time.Minute
)

// ProgressSample is one kept progress report of an attempt.
type ProgressSample struct {
	ObservedAt string          `json:"observed_at"`
	Unit       *string         `json:"unit,omitempty"`
	Current    *float64        `json:"current,omitempty"`
	Total      *float64        `json:"total,omitempty"`
	Message    *string         `json:"message,omitempty"`
	Progress   json.RawMessage `json:"progress"`
}

// progressFields are what a report says in the SDK's envelope ({unit,
// current, total, message, detail, ...}); a field of another type is none.
type progressFields struct {
	Unit    *string  `json:"unit"`
	Current *float64 `json:"current"`
	Total   *float64 `json:"total"`
	Message *string  `json:"message"`
}

func readProgress(progress json.RawMessage) (progressFields, bool) {
	var raw map[string]json.RawMessage
	if json.Unmarshal(progress, &raw) != nil || len(raw) == 0 {
		return progressFields{}, false
	}
	// a value of another type (or null) is left out; a NUL is not text to
	// PostgreSQL (the history column refuses it, and the heartbeat with it)
	text := func(name string) *string {
		var s string
		if v, ok := raw[name]; ok && json.Unmarshal(v, &s) == nil && string(v) != "null" {
			s = strings.ReplaceAll(s, "\x00", "")
			return &s
		}
		return nil
	}
	number := func(name string) *float64 {
		var n float64
		if v, ok := raw[name]; ok && json.Unmarshal(v, &n) == nil && string(v) != "null" {
			return &n
		}
		return nil
	}
	return progressFields{Unit: text("unit"), Current: number("current"), Total: number("total"), Message: text("message")}, true
}

func sameString(a, b *string) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
func sameFloat(a, b *float64) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }

// recordProgressTx keeps the progress attemptID reported at t, if it is due.
func recordProgressTx(ctx context.Context, tx *sql.Tx, attemptID, t string, progress json.RawMessage) error {
	fields, ok := readProgress(progress)
	if !ok {
		return nil
	}
	at, err := time.Parse(time.RFC3339Nano, t)
	if err != nil {
		return err
	}
	var lastAt time.Time
	var last progressFields
	err = tx.QueryRowContext(ctx, `SELECT observed_at,unit,current,total FROM attempt_progress WHERE attempt_id=$1 ORDER BY observed_at DESC LIMIT 1`, attemptID).
		Scan(&lastAt, &last.Unit, &last.Current, &last.Total)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return err
	default:
		phase := !sameString(last.Unit, fields.Unit) || !sameFloat(last.Total, fields.Total)
		since := at.Sub(lastAt)
		moved := !sameFloat(last.Current, fields.Current)
		if !phase && !(since >= ProgressInterval && moved) && since < ProgressIdleInterval {
			return nil
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO attempt_progress(attempt_id,observed_at,unit,current,total,message,progress_json) VALUES($1,$2::timestamptz,$3,$4,$5,$6,$7)
		ON CONFLICT DO NOTHING`, attemptID, t, fields.Unit, fields.Current, fields.Total, fields.Message, string(progress))
	return err
}

// AttemptProgress is the progress kept of an attempt, oldest first, from
// since (zero: all).
func (s *Store) AttemptProgress(ctx context.Context, attemptID string, since time.Time) ([]ProgressSample, error) {
	var exists bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM attempts WHERE id=$1)`, attemptID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrNotFound
	}
	out := []ProgressSample{}
	err := eachRow(ctx, s.db, `SELECT observed_at,unit,current,total,message,progress_json FROM attempt_progress WHERE attempt_id=$1 AND observed_at>=$2 ORDER BY observed_at`,
		[]any{attemptID, since.UTC()}, func(rows *sql.Rows) error {
			var p ProgressSample
			var at time.Time
			var body string
			if err := rows.Scan(&at, &p.Unit, &p.Current, &p.Total, &p.Message, &body); err != nil {
				return err
			}
			p.ObservedAt, p.Progress = at.UTC().Format(time.RFC3339Nano), json.RawMessage(body)
			out = append(out, p)
			return nil
		})
	return out, err
}
