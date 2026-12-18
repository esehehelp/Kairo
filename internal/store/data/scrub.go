package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

type DataPolicy struct {
	ScrubInterval                  time.Duration
	ScrubBytesPerDay               int64
	ConfineFrom                    time.Time
	RunSnapshotInterval            time.Duration
	Replicas                       bool
	EvictionPolicy                 string
	EvictionHalfLife               time.Duration
	ReleaseCheckpointWallsOnOutput bool
	CASThresholdBytes              int64
}

func (s *Store) ConfinesAll(t time.Time) bool {
	from := s.policy.ConfineFrom
	return !from.IsZero() && !t.Before(from)
}

const (
	DefaultScrubInterval    = 7 * 24 * time.Hour
	DefaultScrubBytesPerDay = 200 << 30
)

func (s *Store) SetDataPolicy(p DataPolicy) {
	if p.ScrubInterval <= 0 {
		p.ScrubInterval = DefaultScrubInterval
	}
	if p.ScrubBytesPerDay <= 0 {
		p.ScrubBytesPerDay = DefaultScrubBytesPerDay
	}
	if p.EvictionPolicy == "" {
		p.EvictionPolicy = EvictionPolicyValue
	}
	if p.EvictionHalfLife <= 0 {
		p.EvictionHalfLife = DefaultEvictionHalfLife
	}
	s.policy = p
}

func (s *Store) dataPolicy() DataPolicy {
	p := s.policy
	if p.ScrubInterval <= 0 {
		p.ScrubInterval = DefaultScrubInterval
	}
	if p.ScrubBytesPerDay <= 0 {
		p.ScrubBytesPerDay = DefaultScrubBytesPerDay
	}
	if p.EvictionPolicy == "" {
		p.EvictionPolicy = EvictionPolicyValue
	}
	if p.EvictionHalfLife <= 0 {
		p.EvictionHalfLife = DefaultEvictionHalfLife
	}
	return p
}

type ScrubOrder struct {
	ObjectID       string `json:"object_id"`
	StoreID        string `json:"store_id"`
	Root           string `json:"root"`
	Month          string `json:"month"`
	PackBytes      int64  `json:"pack_bytes"`
	PackSHA256     string `json:"pack_sha256"`
	ManifestSHA256 string `json:"manifest_sha256"`
}

type ScrubResult struct {
	ObjectID       string `json:"object_id"`
	StoreID        string `json:"store_id"`
	ExecutorID     string `json:"executor_id"`
	Bytes          int64  `json:"bytes"`
	SHA256         string `json:"sha256"`
	ManifestSHA256 string `json:"manifest_sha256"`
	CASVerified    bool   `json:"cas_verified,omitempty"`
	Problem        string `json:"problem,omitempty"`
}

func (s *Store) ScrubsToMake(ctx context.Context, executorID string) ([]ScrubOrder, error) {
	policy := s.dataPolicy()
	tx, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return nil, err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	stamp := time.Now().UTC()
	due := stamp.Add(-policy.ScrubInterval).Format(time.RFC3339Nano)
	day := stamp.Add(-24 * time.Hour).Format(time.RFC3339Nano)
	out := []ScrubOrder{}
	for _, d := range declared {
		if d.Class != machine.StoreDurable || !me.Serves(d, executorID) {
			continue
		}
		var read int64
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(o.pack_bytes),0)::bigint FROM object_copies c JOIN data_objects o ON o.id=c.object_id
			WHERE c.store_id=$1 AND c.checked_at IS NOT NULL AND (c.checked_at)::timestamptz>($2)::timestamptz`, d.ID, day).Scan(&read); err != nil {
			return nil, err
		}
		left := policy.ScrubBytesPerDay - read
		err = dbtx.EachRow(ctx, tx, `SELECT c.object_id,c.store_id,c.root,c.month,o.pack_bytes,o.pack_sha256,o.manifest_sha256 FROM object_copies c JOIN data_objects o ON o.id=c.object_id
			WHERE c.store_id=$1 AND c.root=$2 AND c.state='verified' AND (COALESCE(c.checked_at,c.verified_at))::timestamptz<($3)::timestamptz
			ORDER BY COALESCE(c.checked_at,c.verified_at),c.object_id`, []any{d.ID, d.Root, due}, func(rows *sql.Rows) error {
			var o ScrubOrder
			if err := rows.Scan(&o.ObjectID, &o.StoreID, &o.Root, &o.Month, &o.PackBytes, &o.PackSHA256, &o.ManifestSHA256); err != nil {
				return err
			}
			if o.PackBytes <= left || read == 0 && left == policy.ScrubBytesPerDay {
				out = append(out, o)
				left -= o.PackBytes
				read += o.PackBytes
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Store) RecordScrub(ctx context.Context, r ScrubResult) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	me, err := ExecutorInfoTx(ctx, tx, r.ExecutorID)
	if err != nil {
		return err
	}
	var state, path string
	var packBytes int64
	var packSHA, listSHA string
	var projectID sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT c.state,COALESCE(c.path,''),o.pack_bytes,o.pack_sha256,o.manifest_sha256,o.project_scope_id FROM object_copies c JOIN data_objects o ON o.id=c.object_id
		WHERE c.object_id=$1 AND c.store_id=$2 FOR UPDATE OF c`, r.ObjectID, r.StoreID).Scan(&state, &path, &packBytes, &packSHA, &listSHA, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	serves := false
	for _, d := range declared {
		serves = serves || d.ID == r.StoreID && d.Class == machine.StoreDurable && me.Serves(d, r.ExecutorID)
	}
	if !serves {
		return fmt.Errorf("executor %s does not serve durable store %s", r.ExecutorID, r.StoreID)
	}
	if state != "verified" {
		return fmt.Errorf("%w: the copy of %s on %s is %s, not verified", dbtx.ErrStaleEpoch, r.ObjectID, r.StoreID, state)
	}
	problem := r.Problem
	if problem == "" {
		if r.CASVerified {
			if r.ManifestSHA256 != listSHA {
				problem = fmt.Sprintf("cas copy file list sha256 %s; packed as %s", r.ManifestSHA256, listSHA)
			}
		} else if r.Bytes != packBytes || r.SHA256 != packSHA || r.ManifestSHA256 != listSHA {
			problem = fmt.Sprintf("read back as %d bytes, sha256 %s (list %s); packed as %d bytes, sha256 %s (list %s)", r.Bytes, r.SHA256, r.ManifestSHA256, packBytes, packSHA, listSHA)
		}
	}
	t := dbtx.Now()
	if _, err = tx.ExecContext(ctx, `UPDATE object_copies SET checked_at=$1,check_problem=$2,updated_at=$3 WHERE object_id=$4 AND store_id=$5`, t, dbtx.Nullable(problem), t, r.ObjectID, r.StoreID); err != nil {
		return err
	}
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	event, payload := "copy_checked", map[string]any{"store_id": r.StoreID, "path": path}
	if problem != "" {
		event, payload["problem"] = "copy_damaged", problem
	}
	if err = dbtx.AppendEvent(ctx, tx, event, project, "object", r.ObjectID, nil, payload); err != nil {
		return err
	}
	return tx.Commit()
}

type DamagedCopy struct {
	ObjectID  string `json:"object_id"`
	Path      string `json:"path"`
	Problem   string `json:"problem"`
	CheckedAt string `json:"checked_at"`
}
