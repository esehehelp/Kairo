package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"
)

type DatabaseZeroPages struct {
	File      string  `json:"file"`
	Pages     []int64 `json:"pages"`
	FilePages int64   `json:"file_pages"`
}

type DatabaseCheck struct {
	NodeID    string              `json:"node_id"`
	CheckedAt string              `json:"checked_at"`
	AmcheckOK bool                `json:"amcheck_ok"`
	Amcheck   string              `json:"amcheck"`
	ScanError string              `json:"scan_error,omitempty"`
	Files     int                 `json:"files"`
	ZeroPages []DatabaseZeroPages `json:"zero_pages,omitempty"`
}

type LatentPage struct {
	Relation string `json:"relation"`
	Page     int64  `json:"page"`
	Rows     int64  `json:"rows"`
}

type DatabaseCheckResult struct {
	Latent    []LatentPage `json:"latent,omitempty"`
	EmptyZero int          `json:"empty_zero_pages"`
	Alert     string       `json:"alert,omitempty"`
}

type ControlAlert struct {
	Kind    string `json:"kind"`
	Subject string `json:"subject"`
	NodeID  string `json:"node_id,omitempty"`
	Message string `json:"message"`
	Since   string `json:"since"`
}

const (
	AlertDatabaseIntegrity = "database_integrity"
	AlertImportsKept       = "imports_kept"
	AlertPersistentPaused  = "persistent_paused"
	AlertExecutorPolls     = "executor_polls_failing"
	AlertWriterLockBusy    = "writer_lock_busy"
	segmentPages           = 131072
)

var databaseCheckPages = 4096

func (s *Store) RecordDatabaseCheck(ctx context.Context, c DatabaseCheck) (DatabaseCheckResult, error) {
	var result DatabaseCheckResult
	relations := map[string]string{}
	err := eachRow(ctx, s.db, `SELECT pg_relation_filepath(c.oid),c.oid::regclass::text FROM pg_class c WHERE c.relkind IN('r','t','m') AND pg_relation_filepath(c.oid) IS NOT NULL`, nil, func(rows *sql.Rows) error {
		var path, rel string
		if err := rows.Scan(&path, &rel); err != nil {
			return err
		}
		relations[path] = rel
		return nil
	})
	if err != nil {
		return result, err
	}
	examined, reported := 0, 0
	for _, z := range c.ZeroPages {
		reported += len(z.Pages)
	}
	for _, z := range c.ZeroPages {
		base, segment, _ := strings.Cut(z.File, ".")
		rel, heap := relations[base]
		first := int64(0)
		if segment != "" {
			n, err := strconv.ParseInt(segment, 10, 64)
			if err != nil {
				continue
			}
			first = n * segmentPages
		}
		for _, p := range z.Pages {
			if !heap || examined >= databaseCheckPages {
				continue
			}
			examined++
			page := first + p
			rows, err := s.rowsOnPage(ctx, rel, page)
			if err != nil {
				result.Latent = append(result.Latent, LatentPage{Relation: rel, Page: page, Rows: -1})
				continue
			}
			if rows > 0 {
				result.Latent = append(result.Latent, LatentPage{Relation: rel, Page: page, Rows: rows})
			} else {
				result.EmptyZero++
			}
		}
	}
	sort.Slice(result.Latent, func(i, j int) bool {
		a, b := result.Latent[i], result.Latent[j]
		return a.Relation < b.Relation || a.Relation == b.Relation && a.Page < b.Page
	})
	var problems []string
	if !c.AmcheckOK {
		problems = append(problems, "pg_amcheck found problems: "+firstLines(c.Amcheck, 6))
	}
	if len(result.Latent) > 0 {
		var rels []string
		seen := map[string]bool{}
		for _, l := range result.Latent {
			if !seen[l.Relation] {
				seen[l.Relation] = true
				rels = append(rels, l.Relation)
			}
		}
		problems = append(problems, fmt.Sprintf("%d page(s) read as rows by PostgreSQL are zero on disk (lost writes kept only in the page cache) in %s", len(result.Latent), strings.Join(rels, ", ")))
	}
	if c.ScanError != "" {
		problems = append(problems, "the pages on disk were not read: "+c.ScanError)
	}
	if reported > databaseCheckPages && examined >= databaseCheckPages {
		problems = append(problems, fmt.Sprintf("%d zero pages were reported, and only the first %d of the tables' pages were looked at", reported, databaseCheckPages))
	}
	result.Alert = strings.Join(problems, "; ")
	zeros, err := json.Marshal(c.ZeroPages)
	if err != nil {
		return result, err
	}
	latent, err := json.Marshal(result.Latent)
	if err != nil {
		return result, err
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	stamp := now()
	var scanError *string
	if c.ScanError != "" {
		scanError = &c.ScanError
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO database_checks(node_id,checked_at,amcheck_ok,amcheck,scan_error,files,zero_pages_json,latent_json,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		c.NodeID, c.CheckedAt, c.AmcheckOK, c.Amcheck, scanError, c.Files, string(zeros), string(latent), stamp); err != nil {
		return result, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM database_checks WHERE id NOT IN (SELECT id FROM database_checks ORDER BY id DESC LIMIT 500)`); err != nil {
		return result, err
	}
	if err := setControlAlertTx(ctx, tx, AlertDatabaseIntegrity, c.NodeID, result.Alert); err != nil {
		return result, err
	}
	if err := appendCoordinationEventTx(ctx, tx, "database_checked", nil, "node", c.NodeID, nil, map[string]any{"amcheck_ok": c.AmcheckOK, "files": c.Files, "latent_pages": len(result.Latent), "empty_zero_pages": result.EmptyZero, "scan_error": c.ScanError}); err != nil {
		return result, err
	}
	return result, tx.Commit()
}

func (s *Store) rowsOnPage(ctx context.Context, relation string, page int64) (int64, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SET LOCAL enable_indexscan=off; SET LOCAL enable_bitmapscan=off; SET LOCAL enable_indexonlyscan=off`); err != nil {
		return 0, err
	}
	var n int64
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM `+relation+` WHERE ctid>=$1::tid AND ctid<$2::tid`, fmt.Sprintf("(%d,0)", page), fmt.Sprintf("(%d,0)", page+1)).Scan(&n)
	return n, err
}

func firstLines(text string, n int) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if len(lines) > n {
		lines = append(lines[:n], fmt.Sprintf("(%d more lines)", len(lines)-n))
	}
	return strings.Join(lines, " | ")
}

func setControlAlertTx(ctx context.Context, tx *sql.Tx, kind, subject, message string) error {
	var existing string
	err := tx.QueryRowContext(ctx, `SELECT detail_json FROM control_alerts WHERE kind=$1 AND subject=$2`, kind, subject).Scan(&existing)
	had := err == nil
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	stamp := now()
	if message == "" {
		if !had {
			return nil
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM control_alerts WHERE kind=$1 AND subject=$2`, kind, subject); err != nil {
			return err
		}
		return appendCoordinationEventTx(ctx, tx, kind+"_cleared", nil, "node", subject, nil, map[string]string{})
	}
	detail, err := json.Marshal(map[string]string{"message": message})
	if err != nil {
		return err
	}
	if had {
		_, err = tx.ExecContext(ctx, `UPDATE control_alerts SET detail_json=$1,updated_at=$2 WHERE kind=$3 AND subject=$4`, string(detail), stamp, kind, subject)
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO control_alerts(kind,subject,detail_json,since,updated_at) VALUES($1,$2,$3,$4,$4)`, kind, subject, string(detail), stamp); err != nil {
		return err
	}
	return appendCoordinationEventTx(ctx, tx, kind, nil, "node", subject, nil, map[string]string{"message": message})
}

func (s *Store) ControlAlerts(ctx context.Context) ([]ControlAlert, error) {
	out := []ControlAlert{}
	err := eachRow(ctx, s.db, `SELECT kind,subject,'',detail_json,since FROM control_alerts
		UNION ALL SELECT kind,subject,node_id,detail_json,since FROM node_alerts ORDER BY 5,1,2`, nil, func(rows *sql.Rows) error {
		var a ControlAlert
		var detail string
		if err := rows.Scan(&a.Kind, &a.Subject, &a.NodeID, &detail, &a.Since); err != nil {
			return err
		}
		var d struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal([]byte(detail), &d)
		a.Message = d.Message
		if a.NodeID == "" && a.Kind == AlertDatabaseIntegrity {
			a.NodeID = a.Subject
		}
		out = append(out, a)
		return nil
	})
	if err != nil {
		return out, err
	}
	err = eachRow(ctx, s.db, `SELECT x.node_id,count(*),COALESCE(sum(d.content_bytes),0),min(d.source_path),min(d.updated_at) FROM data_objects d JOIN executors x ON x.id=d.executor_id
		WHERE d.kind='import' AND d.delete_source AND d.source_state='kept' AND d.state='packed' GROUP BY x.node_id ORDER BY 1`, nil, func(rows *sql.Rows) error {
		var a ControlAlert
		var n, bytes int64
		var path string
		if err := rows.Scan(&a.NodeID, &n, &bytes, &path, &a.Since); err != nil {
			return err
		}
		a.Kind, a.Subject = AlertImportsKept, a.NodeID
		a.Message = fmt.Sprintf("%d director%s imported with --delete-source kept on its disk (%s), %s among them: kairo data list shows why; kairo data release --all --confirm deletes them", n, map[bool]string{true: "y", false: "ies"}[n == 1], formatBytes(bytes), path)
		out = append(out, a)
		return nil
	})
	if err != nil {
		return out, err
	}
	err = eachRow(ctx, s.db, `SELECT p.external_key,o.name,g.updated_at FROM orchestration_tasks o JOIN coordination_scopes p ON p.id=o.project_scope_id
		JOIN admission_gates g ON g.scope_id=o.task_scope_id AND g.state='closed'
		WHERE o.state IN('pending','running') AND o.policy_id IN($1,$2) ORDER BY 1,2`, []any{policyPersistent, policyPersistentStrong}, func(rows *sql.Rows) error {
		var project, task string
		var a ControlAlert
		if err := rows.Scan(&project, &task, &a.Since); err != nil {
			return err
		}
		a.Kind, a.Subject = AlertPersistentPaused, project+"/"+task
		a.Message = fmt.Sprintf("persistent task %s/%s waits behind its closed task gate, pinning what it reads: %s (kairo task cancel %s %s)", project, task, persistentNotPaused, project, task)
		out = append(out, a)
		return nil
	})
	if err != nil {
		return out, err
	}
	for _, f := range s.polls.failingFor(time.Now().UTC(), pollAlertAfter) {
		a := ControlAlert{Kind: AlertExecutorPolls, Subject: f.executorID, Since: formatInstant(f.since, time.UTC)}
		if err = s.db.QueryRowContext(ctx, `SELECT node_id FROM executors WHERE id=$1`, f.executorID).Scan(&a.NodeID); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return out, err
		}
		a.Message = fmt.Sprintf("executor %s's polls have failed %d time%s in a row, so it reserves no work: %s", f.executorID, f.count, map[bool]string{true: "", false: "s"}[f.count == 1], f.last)
		out = append(out, a)
	}
	if builds, err := s.agentBuildAlerts(ctx); err != nil {
		slog.Warn("agent build alerts not read", "error", err)
	} else {
		out = append(out, builds...)
	}
	if links, err := s.fabricDataLinkAlerts(ctx); err != nil {
		slog.Warn("data link alerts not read", "error", err)
	} else {
		out = append(out, links...)
	}
	if flows, err := s.servicePolicyAlert(ctx); err != nil {
		slog.Warn("service policy alert not read", "error", err)
	} else if flows != nil {
		out = append(out, *flows)
	}
	if lan, err := s.lanTrafficAlert(ctx); err != nil {
		slog.Warn("LAN traffic alert not read", "error", err)
	} else if lan != nil {
		out = append(out, *lan)
	}
	return append(out, s.writerLockAlerts(time.Now())...), nil
}
