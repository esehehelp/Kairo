package dbtx

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"kairo/internal/machine"
)

var (
	ErrNotFound        = errors.New("not found")
	ErrStaleEpoch      = errors.New("stale coordination epoch")
	ErrMachineConflict = errors.New("machine declaration conflicts with work in progress")
)

const LiveLeaseStates = `('reserved','prepared','active','releasing','stale','revocation_requested')`

const decisionLock int64 = 0x4b4149524f

var LockStatement = "SET TRANSACTION READ WRITE; SELECT pg_advisory_xact_lock(" + strconv.FormatInt(decisionLock, 10) + "); SET LOCAL statement_timeout='60s'"

var UnboundedLockStatement = "SET TRANSACTION READ WRITE; SET LOCAL statement_timeout=0; SET LOCAL lock_timeout=0; SET LOCAL idle_in_transaction_session_timeout=0; SELECT pg_advisory_xact_lock(" + strconv.FormatInt(decisionLock, 10) + ")"

func BeginUnboundedWrite(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, UnboundedLockStatement); err != nil {
		tx.Rollback()
		return nil, err
	}
	return tx, nil
}

var lockPools sync.Map

func SetLockPool(db, pool *sql.DB) { lockPools.Store(db, pool) }

func ForgetLockPool(db *sql.DB) { lockPools.Delete(db) }

func BeginWrite(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	if pool, ok := lockPools.Load(db); ok {
		db = pool.(*sql.DB)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, LockStatement); err != nil {
		tx.Rollback()
		return nil, err
	}
	return tx, nil
}

func BeginUnlockedWrite(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, "SET TRANSACTION READ WRITE"); err != nil {
		tx.Rollback()
		return nil, err
	}
	return tx, nil
}

func BeginRead(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	return db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
}

func Exec(ctx context.Context, db *sql.DB, query string, args ...any) (sql.Result, error) {
	tx, err := BeginWrite(ctx, db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return result, tx.Commit()
}

type Queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func EachRow(ctx context.Context, q Queryer, query string, args []any, scan func(*sql.Rows) error) error {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err = scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func Now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

func Nullable(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func Bind(args *[]any, v any) string {
	*args = append(*args, v)
	return "$" + strconv.Itoa(len(*args))
}

func ReadOnlyRefused(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "25006"
}

func BeginReadCommitted(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	return db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
}

func ReadFirst(ctx context.Context, db *sql.DB, run func(*sql.Tx) error) error {
	if tx, err := BeginRead(ctx, db); err == nil {
		err = run(tx)
		if err == nil {
			_, err = tx.ExecContext(ctx, `SELECT 1`)
		}
		_ = tx.Rollback()
		if err == nil || !refusedReading(err) {
			return err
		}
	}
	tx, err := BeginWrite(ctx, db)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = run(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func refusedReading(err error) bool {
	var pgErr *pgconn.PgError
	return errors.Is(err, ErrNeedsWriter) || errors.As(err, &pgErr) && (pgErr.Code == "25006" || pgErr.Code == "25P02")
}

var ErrNeedsWriter = errors.New("a write needs the writer lock")

func Writable(ctx context.Context, tx *sql.Tx) error {
	var readOnly string
	if err := tx.QueryRowContext(ctx, `SELECT current_setting('transaction_read_only')`).Scan(&readOnly); err != nil {
		return err
	}
	if readOnly == "on" {
		return ErrNeedsWriter
	}
	return nil
}

func LockClause(ctx context.Context, tx *sql.Tx, clause string) (string, error) {
	var readOnly string
	if err := tx.QueryRowContext(ctx, `SELECT current_setting('transaction_read_only')`).Scan(&readOnly); err != nil || readOnly == "on" {
		return "", err
	}
	return clause, nil
}

func UniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func ValidateEpoch(ctx context.Context, tx *sql.Tx, attemptID, leaseID string, epoch int64) error {
	var attemptEpoch, leaseEpoch int64
	var actualLease string
	err := tx.QueryRowContext(ctx, `SELECT a.coordination_epoch,l.id,l.coordination_epoch FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, attemptID).Scan(&attemptEpoch, &actualLease, &leaseEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if attemptEpoch != epoch || leaseEpoch != epoch || actualLease != leaseID {
		return fmt.Errorf("%w: attempt/lease epoch does not match", ErrStaleEpoch)
	}
	return nil
}

func ExecutionProject(ctx context.Context, q Queryer, executionID string) (string, error) {
	var projectID string
	err := q.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, executionID).Scan(&projectID)
	return projectID, err
}

func DeclaredHosts(ctx context.Context, q Queryer) ([]machine.Host, error) {
	var hosts []machine.Host
	err := EachRow(ctx, q, `SELECT declaration_json FROM machine_hosts ORDER BY id`, nil, func(rows *sql.Rows) error {
		var body string
		if err := rows.Scan(&body); err != nil {
			return err
		}
		var host machine.Host
		if err := json.Unmarshal([]byte(body), &host); err != nil {
			return fmt.Errorf("stored host declaration: %w", err)
		}
		hosts = append(hosts, host)
		return nil
	})
	return hosts, err
}

func NewSecret(prefix string) (string, string, error) {
	value := make([]byte, 32)
	if _, err := rand.Read(value); err != nil {
		return "", "", err
	}
	token := prefix + base64.RawURLEncoding.EncodeToString(value)
	return token, HashToken(token), nil
}

func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return fmt.Sprintf("%x", sum[:])
}

func FormatAbout(d time.Duration) string {
	minutes := int(d.Round(time.Minute) / time.Minute)
	if minutes < 60 {
		return fmt.Sprintf("%d min", max(1, minutes))
	}
	return fmt.Sprintf("%dh%02dm", minutes/60, minutes%60)
}

func AppendEvent(ctx context.Context, tx *sql.Tx, eventType string, projectScopeID *string, aggregateType, aggregateID string, epoch *int64, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO coordination_events(event_type,project_scope_id,aggregate_type,aggregate_id,coordination_epoch,payload_json,created_at) VALUES($1,$2,$3,$4,$5,$6,$7)`, eventType, projectScopeID, aggregateType, aggregateID, epoch, string(body), Now())
	return err
}

const PruneBatch = 2000

func Infrastructure(err error) bool {
	var pgErr *pgconn.PgError
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	return errors.As(err, &pgErr) || errors.As(err, &connectErr) || errors.As(err, &netErr) || errors.Is(err, driver.ErrBadConn) || pgconn.Timeout(err) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, sql.ErrConnDone) || errors.Is(err, sql.ErrTxDone)
}
