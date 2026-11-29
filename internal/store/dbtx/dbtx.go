// Package dbtx holds what every part of the store shares to read and write
// the database (README: Architecture): beginning a transaction under the
// decision lock, walking rows, the event log, the sentinel errors, the
// coordination epoch a report is checked against, the hosts as declared,
// and the small SQL and text helpers. The store and each domain package
// split from it (store/provenance, store/data, ...) import it, so the
// domains need not import the store.
package dbtx

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"kairo/internal/machine"
)

var (
	// ErrNotFound: what a call names is not recorded.
	ErrNotFound = errors.New("not found")
	// ErrStaleEpoch: a report or an order names an attempt or a lease at a
	// coordination epoch that has moved on.
	ErrStaleEpoch = errors.New("stale coordination epoch")
	// ErrMachineConflict: a machine declaration would move or drop a GPU
	// that a live lease holds, or change a store under a scratch being
	// deleted.
	ErrMachineConflict = errors.New("machine declaration conflicts with work in progress")
)

// LiveLeaseStates are the lease states that hold their resources, as an SQL
// list.
const LiveLeaseStates = `('reserved','prepared','active','releasing','stale','revocation_requested')`

// decisionLock is the key of the transaction-scoped advisory lock that
// BeginWrite takes before anything else. Kairo's decisions (admission,
// leases, launch, gates, preemption, quarantine, commands, device settings,
// machine apply, orchestration) read state and write what follows from it;
// holding one lock for the whole transaction runs them one at a time, as if
// there were a single connection, whatever the pool size and however many
// processes share the database. Reads take no lock and run concurrently.
const decisionLock int64 = 0x4b4149524f // "KAIRO"

// LockStatement makes a transaction writable (connections default to
// read-only, so a write outside BeginWrite fails) and takes the decision
// lock, in one round trip. Tools that write with a connection of their own
// (the SQLite import) begin with it too.
var LockStatement = "SET TRANSACTION READ WRITE; SELECT pg_advisory_xact_lock(" + strconv.FormatInt(decisionLock, 10) + ")"

// BeginWrite begins a writing transaction. It takes the decision lock first,
// so decisions never overlap.
func BeginWrite(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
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

// BeginUnlockedWrite begins a writing transaction without the decision
// lock. It is only for recording a store observation
// (data.Store.RecordStoreObservation) and the single statement that
// refreshes api_tokens.last_used_at, which no decision uses. Copy room,
// shedding, fetch room and evictions read committed store observations
// without locking them. Writers that lock a machine_stores row must do so
// before touching its attempt_scratch, run_outputs or store_observations
// rows. Reports change shared rows with single statements whose conditions
// PostgreSQL rechecks under the row lock.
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

// BeginRead begins a read-only transaction whose statements all see one
// snapshot; it takes no lock.
func BeginRead(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	return db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
}

// Exec runs one writing statement in its own transaction (BeginWrite).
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

// Queryer reads: a pool or a transaction.
type Queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// EachRow runs a query and calls scan on each of its rows.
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

// Now is the time a record is stamped with.
func Now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

// Nullable is value, or NULL when it is empty.
func Nullable(value string) any {
	if value == "" {
		return nil
	}
	return value
}

// Bind appends v to args and returns its placeholder ($n), for a query built
// piece by piece.
func Bind(args *[]any, v any) string {
	*args = append(*args, v)
	return "$" + strconv.Itoa(len(*args))
}

// UniqueViolation reports whether err is a unique constraint's refusal.
func UniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// ValidateEpoch checks that attempt attemptID holds lease leaseID and that
// both are at epoch: what an executor's report of its attempt must name
// (ErrStaleEpoch when it does not; ErrNotFound for no such attempt).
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

// ExecutionProject is the project scope an execution is of.
func ExecutionProject(ctx context.Context, q Queryer, executionID string) (string, error) {
	var projectID string
	err := q.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, executionID).Scan(&projectID)
	return projectID, err
}

// DeclaredHosts are the hosts as declared (machine_hosts).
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

// NewSecret returns prefix followed by 32 random bytes (base64url), and the
// hash under which it is stored (HashToken).
func NewSecret(prefix string) (string, string, error) {
	value := make([]byte, 32)
	if _, err := rand.Read(value); err != nil {
		return "", "", err
	}
	token := prefix + base64.RawURLEncoding.EncodeToString(value)
	return token, HashToken(token), nil
}

// HashToken is the hash a token is stored under.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return fmt.Sprintf("%x", sum[:])
}

// FormatAbout is a rough duration, for messages: minutes under an hour,
// else hours and minutes.
func FormatAbout(d time.Duration) string {
	minutes := int(d.Round(time.Minute) / time.Minute)
	if minutes < 60 {
		return fmt.Sprintf("%d min", max(1, minutes))
	}
	return fmt.Sprintf("%dh%02dm", minutes/60, minutes%60)
}

// AppendEvent appends an event to the coordination event log (GET
// /api/events), in tx.
func AppendEvent(ctx context.Context, tx *sql.Tx, eventType string, projectScopeID *string, aggregateType, aggregateID string, epoch *int64, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO coordination_events(event_type,project_scope_id,aggregate_type,aggregate_id,coordination_epoch,payload_json,created_at) VALUES($1,$2,$3,$4,$5,$6,$7)`, eventType, projectScopeID, aggregateType, aggregateID, epoch, string(body), Now())
	return err
}
