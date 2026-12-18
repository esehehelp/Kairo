package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"kairo/internal/buildinfo"
	"kairo/internal/store/hardware"
	"log/slog"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

var (
	ErrNotFound              = dbtx.ErrNotFound
	ErrIdempotencyConflict   = errors.New("idempotency key was already used for different content")
	ErrGateClosed            = errors.New("coordination admission gate is closed")
	ErrExecutionStarted      = errors.New("execution has already started")
	ErrStaleEpoch            = dbtx.ErrStaleEpoch
	ErrOrchestrationConflict = errors.New("logical task was already declared with different immutable content")
	ErrTaskNameTaken         = errors.New("a task of this name is already declared in another project")
	ErrNoSchema              = errors.New("the database holds no Kairo schema")
	ErrForeignDatabase       = errors.New("the database is not empty and holds no Kairo schema; use an empty database")
	ErrLaunchRevoked         = errors.New("launch authorization was revoked: the launch is called off")
	ErrGangNotReady          = errors.New("gang placement is not prepared on every rank yet")
	ErrGangAborted           = errors.New("gang placement was aborted")
)

var LockStatement = dbtx.LockStatement

const maxConns = 16

const lockConns = 8

const migrationLimit = 30 * time.Minute

type dataStore = data.Store

type Store struct {
	*dataStore
	*hardwareStore
	db       *sql.DB
	lockDB   *sql.DB
	policy   SchedulingPolicy
	lastPass atomic.Int64
	passTurn chan struct{}
	polls    pollFailures
	runs     runHistoryCache
	perf     perfCache
	rooms    roomsCache
	holds    *dbtx.LockHolds
	lockMu   sync.Mutex
	lockLast lockWindow
	thermal  ThermalPolicy

	passThrottle time.Duration
	passEvent    atomic.Int64
	lastRoom     atomic.Int64
	flowsPruned  atomic.Int64
	secretKey    []byte
	daemonAPI    daemonAPI
	offLAN       []string
	roomEvent    atomic.Int64
	lastTasks    atomic.Int64
	tasksEvent   atomic.Int64
	build        string
	started      time.Time
}

func Open(dsn string) (*Store, error) { return open(dsn, true, nil) }

func OpenExisting(dsn string) (*Store, error) { return open(dsn, false, nil) }

func open(dsn string, create bool, tracer pgx.QueryTracer) (*Store, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("database url: %w", err)
	}
	config.RuntimeParams["default_transaction_read_only"] = "on"
	for name, value := range map[string]string{"application_name": "kairo", "lock_timeout": "30s", "idle_in_transaction_session_timeout": "5min", "statement_timeout": "10min"} {
		if config.RuntimeParams[name] == "" {
			config.RuntimeParams[name] = value
		}
	}
	config.Tracer = tracer
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	db.SetConnMaxIdleTime(5 * time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), migrationLimit)
	defer cancel()
	if err := migrate(ctx, db, create); err != nil {
		db.Close()
		return nil, err
	}
	holds := dbtx.NewLockHolds()
	lockConfig := config.Copy()
	lockConfig.Tracer = holds
	if tracer != nil {
		lockConfig.Tracer = dbtx.Tracers{tracer, holds}
	}
	lockDB := stdlib.OpenDB(*lockConfig)
	lockDB.SetMaxOpenConns(lockConns)
	lockDB.SetMaxIdleConns(lockConns)
	lockDB.SetConnMaxIdleTime(5 * time.Minute)
	dbtx.SetLockPool(db, lockDB)
	s := &Store{db: db, lockDB: lockDB, holds: holds, passTurn: make(chan struct{}, 1), policy: SchedulingPolicy{DiskMinFreeBytes: DefaultDiskMinFreeBytes}, build: buildinfo.Version(), started: time.Now().UTC()}
	s.dataStore = data.New(db, dataCallbacks{})
	s.hardwareStore = hardware.New(db)
	return s, nil
}

func Migrations() ([]string, error) {
	names, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		return nil, err
	}
	var files []string
	for _, entry := range names {
		files = append(files, entry.Name())
	}
	sort.Strings(files)
	out := make([]string, 0, len(files))
	for i, name := range files {
		number, _, ok := strings.Cut(name, "_")
		if n, err := strconv.Atoi(number); !ok || err != nil || n != i+1 {
			return nil, fmt.Errorf("migration %s is out of sequence", name)
		}
		body, err := migrationFiles.ReadFile(path.Join("migrations", name))
		if err != nil {
			return nil, err
		}
		out = append(out, string(body))
	}
	return out, nil
}

func migrate(ctx context.Context, db *sql.DB, create bool) error {
	tx, err := dbtx.BeginUnboundedWrite(ctx, db)
	if err != nil {
		return fmt.Errorf("connect to the database: %w", err)
	}
	defer tx.Rollback()
	if err := migrateTx(ctx, tx, create); err != nil {
		return err
	}
	return tx.Commit()
}

func CreateSchema(ctx context.Context, tx *sql.Tx) error {
	return CreateSchemaAt(ctx, tx, 0)
}

func CreateSchemaAt(ctx context.Context, tx *sql.Tx, version int) error {
	var versioned bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('schema_version') IS NOT NULL`).Scan(&versioned); err != nil {
		return err
	}
	if versioned {
		return errors.New("the database already holds a Kairo schema; use an empty database")
	}
	return migrateTo(ctx, tx, true, version)
}

func MigrateTx(ctx context.Context, tx *sql.Tx) error {
	return migrateTx(ctx, tx, false)
}

func migrateTx(ctx context.Context, tx *sql.Tx, create bool) error {
	return migrateTo(ctx, tx, create, 0)
}

func migrateTo(ctx context.Context, tx *sql.Tx, create bool, target int) error {
	steps, err := Migrations()
	if err != nil {
		return err
	}
	if target > 0 && target < len(steps) {
		steps = steps[:target]
	}
	if err := checkDatabase(ctx, tx); err != nil {
		return err
	}
	var versioned bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('schema_version') IS NOT NULL`).Scan(&versioned); err != nil {
		return err
	}
	version := 0
	if versioned {
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM schema_version`).Scan(&version); err != nil {
			return err
		}
	} else {
		if !create {
			return ErrNoSchema
		}
		var tables int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_tables WHERE schemaname=current_schema()`).Scan(&tables); err != nil {
			return err
		}
		if tables != 0 {
			return ErrForeignDatabase
		}
	}
	if version > len(steps) {
		return fmt.Errorf("the database schema is version %d, newer than this Kairo knows (%d)", version, len(steps))
	}
	upgrade := version > 0
	created := time.Now()
	for v := version + 1; v <= len(steps); v++ {
		started := time.Now()
		if upgrade {
			slog.Default().Info("schema migration started", "version", v)
		}
		if _, err := tx.ExecContext(ctx, steps[v-1]); err != nil {
			slog.Default().Error("schema migration failed", "version", v, "took", time.Since(started).Round(time.Millisecond).String(), "error", err)
			return fmt.Errorf("apply schema migration %d: %w", v, err)
		}
		if upgrade {
			slog.Default().Info("schema migration applied", "version", v, "took", time.Since(started).Round(time.Millisecond).String())
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO schema_version(version,applied_at) VALUES($1,$2)`, v, now()); err != nil {
			return err
		}
	}
	if !upgrade && len(steps) > 0 {
		slog.Default().Debug("schema created", "version", len(steps), "took", time.Since(created).Round(time.Millisecond).String())
	}
	return nil
}

func checkDatabase(ctx context.Context, tx *sql.Tx) error {
	var encoding string
	var bytewise bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_encoding_to_char(encoding),'B'<'a' AND 'a-z'<'a.b' AND 'Z'<'_' AND '9Z'<'9_' FROM pg_database WHERE datname=current_database()`).Scan(&encoding, &bytewise); err != nil {
		return err
	}
	if encoding != "UTF8" || !bytewise {
		return fmt.Errorf("the database must use encoding UTF8 and collation C (it has %s, and its collation does not compare text byte by byte); create it with CREATE DATABASE ... TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'", encoding)
	}
	return nil
}

func (s *Store) beginWrite(ctx context.Context) (*sql.Tx, error) { return beginWriteDB(ctx, s.db) }

func (s *Store) beginUnlockedWrite(ctx context.Context) (*sql.Tx, error) {
	return dbtx.BeginUnlockedWrite(ctx, s.db)
}

func beginWriteDB(ctx context.Context, db *sql.DB) (*sql.Tx, error) { return dbtx.BeginWrite(ctx, db) }

func (s *Store) beginRead(ctx context.Context) (*sql.Tx, error) { return dbtx.BeginRead(ctx, s.db) }

func (s *Store) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return dbtx.Exec(ctx, s.db, query, args...)
}

func (s *Store) execUnlocked(ctx context.Context, query string, args ...any) (sql.Result, error) {
	tx, err := s.beginUnlockedWrite(ctx)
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

func (s *Store) Close() error {
	dbtx.ForgetLockPool(s.db)
	return errors.Join(s.lockDB.Close(), s.db.Close())
}

func now() string                    { return dbtx.Now() }
func bind(args *[]any, v any) string { return dbtx.Bind(args, v) }
func uniqueViolation(err error) bool { return dbtx.UniqueViolation(err) }

func (s *Store) WriterLockHolding(longer time.Duration) []dbtx.LockHold {
	if s.holds == nil {
		return nil
	}
	return s.holds.Holding(longer)
}

func (s *Store) OnSlowLockedStatement(f func(dbtx.SlowStatement)) {
	if s.holds != nil {
		s.holds.SetOnSlow(f)
	}
}

func (s *Store) WriterLockHolds() ([]dbtx.LockHold, time.Duration) {
	if s.holds == nil {
		return nil, 0
	}
	holds, window := s.holds.Take()
	s.noteLockWindow(holds, window, time.Now())
	return holds, window
}

type lockWindow struct {
	at     time.Time
	window time.Duration
	holds  []dbtx.LockHold
}

func (s *Store) noteLockWindow(holds []dbtx.LockHold, window time.Duration, at time.Time) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	s.lockLast = lockWindow{at: at, window: window, holds: holds}
}

var (
	lockBusyShare  = 0.75
	lockBusyFresh  = 15 * time.Minute
	lockStuckAfter = time.Minute
)

func (s *Store) writerLockAlerts(now time.Time) []ControlAlert {
	var out []ControlAlert
	if s.holds != nil {
		for _, h := range s.holds.Holding(lockStuckAfter) {
			out = append(out, ControlAlert{Kind: AlertWriterLockBusy, Subject: h.Holder, Since: formatInstant(now.Add(-h.Total), time.UTC),
				Message: fmt.Sprintf("the writer lock has been held for %s by %s, so every agent request that writes waits behind it (the daemon logs 'writer lock still held' every ten minutes)", h.Total.Round(time.Second), h.Holder)})
		}
	}
	s.lockMu.Lock()
	last := s.lockLast
	s.lockMu.Unlock()
	if last.window <= 0 || now.Sub(last.at) > lockBusyFresh {
		return out
	}
	var total time.Duration
	for _, h := range last.holds {
		total += h.Total
	}
	share := total.Seconds() / last.window.Seconds()
	if share < lockBusyShare {
		return out
	}
	var top []string
	for i, h := range last.holds {
		if i == 3 {
			break
		}
		top = append(top, fmt.Sprintf("%s %.0f%% (at most %.1f s)", h.Holder, 100*h.Total.Seconds()/last.window.Seconds(), h.Max.Seconds()))
	}
	return append(out, ControlAlert{Kind: AlertWriterLockBusy, Subject: "daemon", Since: formatInstant(last.at.Add(-last.window), time.UTC),
		Message: fmt.Sprintf("the writer lock was held %.0f%% of the %s to %s, so agent requests waited: %s", 100*share, last.window.Round(time.Minute),
			formatInstant(last.at, time.UTC), strings.Join(top, ", "))})
}
