package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const (
	ProgressInterval     = 30 * time.Second
	ProgressIdleInterval = 5 * time.Minute
)

type ProgressSample struct {
	ObservedAt string          `json:"observed_at"`
	Unit       *string         `json:"unit,omitempty"`
	Current    *float64        `json:"current,omitempty"`
	Total      *float64        `json:"total,omitempty"`
	Message    *string         `json:"message,omitempty"`
	Progress   json.RawMessage `json:"progress"`
}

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
