package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

type AuditEntry struct {
	ID         int64           `json:"id"`
	At         string          `json:"at"`
	TokenID    string          `json:"token_id,omitempty"`
	Principal  string          `json:"principal"`
	Kind       string          `json:"kind"`
	OnBehalfOf *string         `json:"on_behalf_of,omitempty"`
	Session    *string         `json:"session,omitempty"`
	Harness    *string         `json:"harness,omitempty"`
	Model      *string         `json:"model,omitempty"`
	Effort     *string         `json:"effort,omitempty"`
	Method     string          `json:"method"`
	Route      string          `json:"route"`
	Path       string          `json:"path"`
	Status     int             `json:"status"`
	Reason     *string         `json:"reason,omitempty"`
	Caller     json.RawMessage `json:"caller,omitempty"`
}

type AuditFilter struct {
	Since     time.Time
	Principal string
	Limit     int
}

func (s *Store) RecordAudit(ctx context.Context, e AuditEntry) error {
	_, err := s.BeginAudit(ctx, e)
	return err
}

func (s *Store) BeginAudit(ctx context.Context, e AuditEntry) (int64, error) {
	if e.At == "" {
		e.At = now()
	}
	tx, err := s.beginUnlockedWrite(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var id int64
	var caller *string
	if len(e.Caller) != 0 {
		text := string(e.Caller)
		caller = &text
	}
	if err = tx.QueryRowContext(ctx, `INSERT INTO audit_log(at,token_id,principal,kind,on_behalf_of,session,method,route,path,status,reason,caller_json,harness,model,effort) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) RETURNING id`,
		e.At, nullable(e.TokenID), e.Principal, e.Kind, e.OnBehalfOf, e.Session, e.Method, e.Route, e.Path, e.Status, e.Reason, caller, e.Harness, e.Model, e.Effort).Scan(&id); err != nil {
		return 0, err
	}
	return id, tx.Commit()
}

func (s *Store) FinishAudit(ctx context.Context, id int64, status int) error {
	tx, err := s.beginUnlockedWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `UPDATE audit_log SET status=$1 WHERE id=$2`, status, id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ListAudit(ctx context.Context, f AuditFilter) ([]AuditEntry, error) {
	if f.Limit <= 0 || f.Limit > 1000 {
		f.Limit = 100
	}
	out := []AuditEntry{}
	err := eachRow(ctx, s.db, `SELECT id,at,COALESCE(token_id,''),principal,kind,on_behalf_of,session,method,route,path,status,reason,caller_json,harness,model,effort FROM audit_log
		WHERE at::timestamptz>=$1::text::timestamptz AND ($2='' OR principal=$2 OR on_behalf_of=$2) ORDER BY id DESC LIMIT $3`,
		[]any{f.Since.UTC().Format(time.RFC3339Nano), f.Principal, f.Limit}, func(rows *sql.Rows) error {
			var e AuditEntry
			var caller *string
			if err := rows.Scan(&e.ID, &e.At, &e.TokenID, &e.Principal, &e.Kind, &e.OnBehalfOf, &e.Session, &e.Method, &e.Route, &e.Path, &e.Status, &e.Reason, &caller, &e.Harness, &e.Model, &e.Effort); err != nil {
				return err
			}
			if caller != nil {
				e.Caller = json.RawMessage(*caller)
			}
			out = append(out, e)
			return nil
		})
	return out, err
}
