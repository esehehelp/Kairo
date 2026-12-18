package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const copyTokenLife = 12 * time.Hour

type CopySource struct {
	Local   bool   `json:"local,omitempty"`
	StoreID string `json:"store_id"`
	Root    string `json:"root"`
	Addr    string `json:"addr,omitempty"`
	Token   string `json:"token,omitempty"`
	Month   string `json:"month,omitempty"`
}

type CopyOrder struct {
	ObjectID       string             `json:"object_id"`
	StoreID        string             `json:"store_id"`
	Root           string             `json:"root"`
	Month          string             `json:"month"`
	PackBytes      int64              `json:"pack_bytes"`
	PackSHA256     string             `json:"pack_sha256"`
	ManifestSHA256 string             `json:"manifest_sha256"`
	Source         CopySource         `json:"source"`
	Description    *ObjectDescription `json:"description,omitempty"`
	DescribeOnly   bool               `json:"describe_only,omitempty"`
	Shed           bool               `json:"shed,omitempty"`
	Drop           bool               `json:"drop,omitempty"`
	SendList       bool               `json:"send_list,omitempty"`
	ListOnly       bool               `json:"list_only,omitempty"`
	CoveredBy      *CoverCheck        `json:"covered_by,omitempty"`
	Abandon        bool               `json:"abandon,omitempty"`
	Reserved       string             `json:"reserved,omitempty"`
}

type CopyMade struct {
	ObjectID       string `json:"object_id"`
	StoreID        string `json:"store_id"`
	ExecutorID     string `json:"executor_id"`
	Path           string `json:"path"`
	ManifestPath   string `json:"manifest_path"`
	Bytes          int64  `json:"bytes"`
	SHA256         string `json:"sha256"`
	ManifestSHA256 string `json:"manifest_sha256"`
	Described      bool   `json:"described,omitempty"`
}

type PackRead struct {
	StoreID string `json:"store_id"`
	Root    string `json:"root"`
	Month   string `json:"month,omitempty"`
}

var ErrCopyMismatch = errors.New("the copy does not match the pack")

type executorInfo struct {
	id       string
	nodeID   string
	Enabled  bool
	attrs    map[string]string
	chains   bool
	landings bool
	seen     time.Time
}

const executorInfoColumns = `id,node_id,enabled,attributes_json,snapshot_chains,snapshot_landings,COALESCE(last_seen_at,'')`

const sourceLiveWindow = time.Minute

func scanExecutorInfo(row interface{ Scan(...any) error }) (executorInfo, error) {
	var info executorInfo
	var attrs, seen string
	if err := row.Scan(&info.id, &info.nodeID, &info.Enabled, &attrs, &info.chains, &info.landings, &seen); err != nil {
		return info, err
	}
	_ = json.Unmarshal([]byte(attrs), &info.attrs)
	info.seen, _ = time.Parse(time.RFC3339Nano, seen)
	return info, nil
}

func (info executorInfo) live(now time.Time) bool {
	return !info.seen.IsZero() && now.Sub(info.seen) <= sourceLiveWindow
}

func GoingNodesTx(ctx context.Context, q dbtx.Queryer) (map[string]bool, error) {
	goes := map[string]bool{}
	err := dbtx.EachRow(ctx, q, `SELECT declaration_json FROM machine_hosts`, nil, func(rows *sql.Rows) error {
		var body string
		if err := rows.Scan(&body); err != nil {
			return err
		}
		var host machine.Host
		if json.Unmarshal([]byte(body), &host) != nil || !host.ComesAndGoes {
			return nil
		}
		for _, node := range host.Nodes {
			goes[node] = true
		}
		return nil
	})
	return goes, err
}

func ExecutorInfoTx(ctx context.Context, q dbtx.Queryer, executorID string) (executorInfo, error) {
	info, err := scanExecutorInfo(q.QueryRowContext(ctx, `SELECT `+executorInfoColumns+` FROM executors WHERE id=$1`, executorID))
	if errors.Is(err, sql.ErrNoRows) {
		return info, dbtx.ErrNotFound
	}
	return info, err
}

func nodeExecutorsTx(ctx context.Context, q dbtx.Queryer, nodeID string, enabledOnly bool) ([]executorInfo, error) {
	var out []executorInfo
	err := dbtx.EachRow(ctx, q, `SELECT `+executorInfoColumns+` FROM executors WHERE node_id=$1 AND (enabled OR NOT $2) ORDER BY id`, []any{nodeID, enabledOnly}, func(rows *sql.Rows) error {
		info, err := scanExecutorInfo(rows)
		if err != nil {
			return err
		}
		out = append(out, info)
		return nil
	})
	return out, err
}

func (info executorInfo) Serves(s machine.Store, executorID string) bool {
	return info.Enabled && s.Node == info.nodeID && (s.Executor == executorID || s.Executor == "")
}

func storeServerTx(ctx context.Context, q dbtx.Queryer, s machine.Store) (executorInfo, bool, error) {
	executors, err := nodeExecutorsTx(ctx, q, s.Node, true)
	if err != nil {
		return executorInfo{}, false, err
	}
	for _, x := range executors {
		if x.Serves(s, x.id) && x.attrs["pack_addr"] != "" {
			return x, true, nil
		}
	}
	return executorInfo{}, false, nil
}

func CopyTargetsTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store) ([]machine.Store, error) {
	var durable []machine.Store
	for _, s := range declared {
		if s.Class == machine.StoreDurable && s.MovedFrom == "" && !s.Drain {
			durable = append(durable, s)
		}
	}
	sort.Slice(durable, func(i, j int) bool { return durable[i].ID < durable[j].ID })
	var out []machine.Store
	for _, s := range durable {
		if s.Executor != "" {
			info, err := ExecutorInfoTx(ctx, q, s.Executor)
			if err != nil && !errors.Is(err, dbtx.ErrNotFound) {
				return nil, err
			}
			if err != nil || !info.Enabled {
				continue
			}
		}
		out = append(out, s)
	}
	return out, nil
}

const unknownRoom = int64(1) << 62

func copyRoomTx(ctx context.Context, tx *sql.Tx, s machine.Store) (int64, error) {
	var usable bool
	var free sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT o.usable,CASE WHEN o.usable AND o.free_bytes IS NOT NULL THEN o.free_bytes
		- (SELECT COALESCE(SUM(d.pack_bytes),0)::bigint FROM object_copies c JOIN data_objects d ON d.id=c.object_id
		   WHERE c.store_id=o.store_id AND (c.state='copying' OR c.state='verified' AND c.verified_at::timestamptz>o.observed_at::timestamptz))
		+ (SELECT COALESCE(SUM(d.pack_bytes),0)::bigint FROM coordination_events e JOIN data_objects d ON d.id=e.aggregate_id
		   WHERE e.event_type='copy_shed' AND e.payload_json::jsonb->>'store_id'=o.store_id AND e.created_at::timestamptz>o.observed_at::timestamptz) END
		FROM store_observations o WHERE o.store_id=$1`, s.ID).Scan(&usable, &free)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return unknownRoom, nil
	case err != nil:
		return 0, err
	case !usable:
		return 0, nil
	case !free.Valid:
		return unknownRoom, nil
	}
	return free.Int64 - s.ReserveFreeBytes, nil
}

func (s *Store) AbandonCopy(ctx context.Context, executorID, objectID, storeID, reserved string) error {
	if reserved == "" {
		return fmt.Errorf("%w: which copy of %s to %s is abandoned is not said", dbtx.ErrStaleEpoch, objectID, storeID)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var sourceStore string
	var replica bool
	var projectID *string
	err = tx.QueryRowContext(ctx, `SELECT d.store_id,EXISTS(SELECT 1 FROM object_copies v WHERE v.object_id=c.object_id AND v.state='verified'),d.project_scope_id
		FROM object_copies c JOIN data_objects d ON d.id=c.object_id WHERE c.object_id=$1 AND c.store_id=$2 AND c.executor_id=$3 AND c.state='copying' AND c.created_at=$4 FOR UPDATE OF c`,
		objectID, storeID, executorID, reserved).Scan(&sourceStore, &replica, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	still := replica
	for _, d := range declared {
		still = still || d.ID == sourceStore
	}
	if still {
		return fmt.Errorf("%w: the copy of %s to %s can still be made", dbtx.ErrStaleEpoch, objectID, storeID)
	}
	if err := checkTransition(recCopy, "copying", noRecord); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM object_copies WHERE object_id=$1 AND store_id=$2 AND executor_id=$3 AND state='copying' AND created_at=$4`, objectID, storeID, executorID, reserved); err != nil {
		return err
	}
	if err = dbtx.AppendEvent(ctx, tx, "copy_abandoned", projectID, "object", objectID, nil, map[string]any{"store_id": storeID, "executor_id": executorID, "source_store_id": sourceStore}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) CopiesToMake(ctx context.Context, executorID string) ([]CopyOrder, error) {
	var out []CopyOrder
	err := dbtx.ReadFirst(ctx, s.db, func(tx *sql.Tx) (err error) {
		out, err = s.copiesToMakeTx(ctx, tx, executorID)
		return err
	})
	return out, err
}

func (s *Store) copiesToMakeTx(ctx context.Context, tx *sql.Tx, executorID string) ([]CopyOrder, error) {
	var err error
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return nil, err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	byID := map[string]machine.Store{}
	for _, d := range declared {
		byID[d.ID] = d
	}
	t := dbtx.Now()
	if err = dropOutlivedSnapshotsTx(ctx, tx, me, executorID, declared); err != nil {
		return nil, err
	}
	targets, err := CopyTargetsTx(ctx, tx, declared)
	if err != nil {
		return nil, err
	}
	served, drains := false, false
	for _, target := range targets {
		served = served || me.Serves(target, executorID)
	}
	for _, d := range declared {
		drains = drains || d.Class == machine.StoreDurable && d.Drain && me.Serves(d, executorID)
	}
	room := map[string]int64{}
	if served {
		for _, target := range targets {
			room[target.ID], err = copyRoomTx(ctx, tx, target)
			if err != nil {
				return nil, err
			}
		}
		var due []struct {
			id, created, projectID, node string
			bytes                        int64
		}
		err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.created_at,COALESCE(d.project_scope_id,''),COALESCE(d.pack_bytes,0),COALESCE(x.node_id,'') FROM data_objects d LEFT JOIN executors x ON x.id=d.executor_id
			WHERE d.state='packed' AND d.lifecycle='durable' AND NOT (d.kind='output' AND COALESCE(d.files,-1)=0) AND NOT EXISTS(SELECT 1 FROM object_copies c WHERE c.object_id=d.id)
			AND EXISTS(SELECT 1 FROM machine_stores m WHERE m.id=d.store_id) ORDER BY d.packed_at,d.id`, nil, func(rows *sql.Rows) error {
			var d struct {
				id, created, projectID, node string
				bytes                        int64
			}
			if err := rows.Scan(&d.id, &d.created, &d.projectID, &d.bytes, &d.node); err != nil {
				return err
			}
			due = append(due, d)
			return nil
		})
		if err != nil {
			return nil, err
		}
		for _, d := range due {
			var target machine.Store
			found := false
			for _, local := range []bool{true, false} {
				for _, t := range targets {
					if (t.Node == d.node) == local && room[t.ID] >= d.bytes {
						target, found = t, true
						break
					}
				}
				if found {
					break
				}
			}
			if !found || !me.Serves(target, executorID) {
				continue
			}
			month := d.created[0:4] + d.created[5:7]
			if err := checkMade(recCopy, "copying"); err != nil {
				return nil, err
			}
			result, err := tx.ExecContext(ctx, `INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'copying',$6,$7)
				ON CONFLICT(object_id,store_id) DO NOTHING`, d.id, target.ID, executorID, target.Root, month, t, t)
			if err != nil {
				return nil, err
			}
			if n, _ := result.RowsAffected(); n == 0 {
				continue
			}
			if room[target.ID] != unknownRoom {
				room[target.ID] -= d.bytes
			}
			var project *string
			if d.projectID != "" {
				project = &d.projectID
			}
			if err = dbtx.AppendEvent(ctx, tx, "copy_ordered", project, "object", d.id, nil, map[string]any{"store_id": target.ID, "executor_id": executorID}); err != nil {
				return nil, err
			}
		}
		if err = orderReplicasTx(ctx, tx, me, executorID, targets, declared, room, t, s.dataPolicy().Replicas); err != nil {
			return nil, err
		}
	}
	localCopies, err := localCopiesTx(ctx, tx, me, executorID, byID)
	if err != nil {
		return nil, err
	}
	type row struct {
		order                         CopyOrder
		sourceExecutor, sourceStoreID string
		sourceRoot, reserved          string
		replica, abandoning           bool
	}
	var rows []row
	err = dbtx.EachRow(ctx, tx, `SELECT c.object_id,c.store_id,c.root,c.month,d.pack_bytes,d.pack_sha256,d.manifest_sha256,d.executor_id,d.store_id,d.root,
		EXISTS(SELECT 1 FROM object_copies v WHERE v.object_id=c.object_id AND v.state='verified') AS replica,c.created_at,c.abandon_ordered_at IS NOT NULL
		FROM object_copies c JOIN data_objects d ON d.id=c.object_id WHERE c.executor_id=$1 AND c.state='copying' ORDER BY replica,c.created_at,c.object_id`, []any{executorID}, func(r *sql.Rows) error {
		var x row
		if err := r.Scan(&x.order.ObjectID, &x.order.StoreID, &x.order.Root, &x.order.Month, &x.order.PackBytes, &x.order.PackSHA256, &x.order.ManifestSHA256,
			&x.sourceExecutor, &x.sourceStoreID, &x.sourceRoot, &x.replica, &x.reserved, &x.abandoning); err != nil {
			return err
		}
		rows = append(rows, x)
		return nil
	})
	if err != nil {
		return nil, err
	}
	expires := time.Now().UTC().Add(copyTokenLife).Format(time.RFC3339Nano)
	out := []CopyOrder{}
	for _, x := range rows {
		if d, ok := byID[x.order.StoreID]; !ok || d.Class != machine.StoreDurable || d.Root != x.order.Root || d.Drain || !me.Serves(d, executorID) {
			if err := checkTransition(recCopy, "copying", noRecord); err != nil {
				return nil, err
			}
			result, err := tx.ExecContext(ctx, `DELETE FROM object_copies WHERE object_id=$1 AND store_id=$2 AND executor_id=$3 AND state='copying'`, x.order.ObjectID, x.order.StoreID, executorID)
			if err != nil {
				return nil, err
			}
			if n, _ := result.RowsAffected(); n == 1 {
				if free, ok := room[x.order.StoreID]; ok && free != unknownRoom {
					room[x.order.StoreID] += x.order.PackBytes
				}
			}
			continue
		}
		if _, declared := byID[x.sourceStoreID]; !x.replica && !declared {
			if !x.abandoning {
				if _, err := tx.ExecContext(ctx, `UPDATE object_copies SET abandon_ordered_at=$1 WHERE object_id=$2 AND store_id=$3 AND state='copying' AND abandon_ordered_at IS NULL`, t, x.order.ObjectID, x.order.StoreID); err != nil {
					return nil, err
				}
			}
			o := x.order
			o.Abandon, o.Reserved = true, x.reserved
			out = append(out, o)
			continue
		}
		if x.abandoning {
			if _, err := tx.ExecContext(ctx, `UPDATE object_copies SET created_at=$1,abandon_ordered_at=NULL,updated_at=$1 WHERE object_id=$2 AND store_id=$3 AND state='copying'`, t, x.order.ObjectID, x.order.StoreID); err != nil {
				return nil, err
			}
		}
		o := x.order
		if src, ok := localCopies[o.ObjectID]; ok && x.replica && src.StoreID != o.StoreID {
			o.Source = src
			out = append(out, o)
			continue
		}
		if x.replica {
			src, node, found, err := remoteCopyTx(ctx, tx, me, executorID, o.ObjectID, byID)
			if err != nil {
				return nil, err
			}
			if found {
				token, hash, err := dbtx.NewSecret("kairo_pack_")
				if err != nil {
					return nil, err
				}
				if _, err = tx.ExecContext(ctx, `UPDATE object_copies SET token_hash=$1,token_expires_at=$2,source_store_id=$3,source_root=$4,source_month=$5,source_node_id=$6,updated_at=$7 WHERE object_id=$8 AND store_id=$9`,
					hash, expires, src.StoreID, src.Root, src.Month, node, t, o.ObjectID, o.StoreID); err != nil {
					return nil, err
				}
				src.Token = token
				o.Source = src
				out = append(out, o)
				continue
			}
		}
		o.Source = CopySource{StoreID: x.sourceStoreID, Root: x.sourceRoot}
		var source executorInfo
		src, declared := byID[x.sourceStoreID]
		if declared {
			if source, _, err = storeServerTx(ctx, tx, src); err != nil {
				return nil, err
			}
		}
		if declared && src.Root == x.sourceRoot && me.Serves(src, executorID) {
			o.Source.Local = true
		} else {
			o.Source.Addr = source.attrs["pack_addr"]
			token, hash, err := dbtx.NewSecret("kairo_pack_")
			if err != nil {
				return nil, err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE object_copies SET token_hash=$1,token_expires_at=$2,updated_at=$3 WHERE object_id=$4 AND store_id=$5`,
				hash, expires, t, o.ObjectID, o.StoreID); err != nil {
				return nil, err
			}
			o.Source.Token = token
		}
		out = append(out, o)
	}
	ids := make([]string, len(out))
	for i, o := range out {
		ids[i] = o.ObjectID
	}
	descriptions, err := describeObjectsTx(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	for i := range out {
		if d, ok := descriptions[out[i].ObjectID]; ok {
			out[i].Description = &d
		}
	}
	describe, err := describeOrdersTx(ctx, tx, me, executorID)
	if err != nil {
		return nil, err
	}
	out = append(out, describe...)
	if served || drains {
		shed, err := shedOrdersTx(ctx, tx, me, executorID, targets, byID, room, s.dataPolicy().ScrubInterval)
		if err != nil {
			return nil, err
		}
		out = append(out, shed...)
	}
	superseded, err := supersessionOrdersTx(ctx, tx, me, executorID, declared)
	if err != nil {
		return nil, err
	}
	out = append(out, superseded...)
	lists, err := listOrdersTx(ctx, tx, me, executorID, declared)
	if err != nil {
		return nil, err
	}
	out = append(out, lists...)
	return out, nil
}

func (s *Store) AuthorizePackRead(ctx context.Context, nodeID, objectID, token string) (PackRead, error) {
	var read PackRead
	var expires string
	err := s.db.QueryRowContext(ctx, `SELECT d.store_id,d.root,c.token_expires_at FROM data_objects d JOIN executors x ON x.id=d.executor_id
		JOIN object_copies c ON c.object_id=d.id AND c.state='copying' AND c.token_hash=$1 AND c.source_store_id IS NULL
		WHERE d.id=$2 AND d.state='packed' AND x.node_id=$3`, dbtx.HashToken(token), objectID, nodeID).Scan(&read.StoreID, &read.Root, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		var month sql.NullString
		err = s.db.QueryRowContext(ctx, `SELECT c.source_store_id,c.source_root,c.source_month,c.token_expires_at FROM object_copies c
			WHERE c.object_id=$1 AND c.token_hash=$2 AND c.state='copying' AND c.source_node_id=$3`, objectID, dbtx.HashToken(token), nodeID).Scan(&read.StoreID, &read.Root, &month, &expires)
		read.Month = month.String
	}
	if errors.Is(err, sql.ErrNoRows) {
		var month sql.NullString
		err = s.db.QueryRowContext(ctx, `SELECT p.source_store_id,p.source_root,p.source_month,p.token_expires_at FROM object_placements p
			WHERE p.object_id=$1 AND p.token_hash=$2 AND p.state='fetching' AND p.source_node_id=$3`, objectID, dbtx.HashToken(token), nodeID).Scan(&read.StoreID, &read.Root, &month, &expires)
		read.Month = month.String
	}
	if errors.Is(err, sql.ErrNoRows) {
		var month sql.NullString
		err = s.db.QueryRowContext(ctx, `SELECT pp.source_store_id,pp.source_root,pp.source_month,pp.token_expires_at FROM placement_parts pp
			JOIN object_placements p ON p.object_id=pp.object_id AND p.store_id=pp.store_id AND p.state='fetching'
			WHERE pp.part_id=$1 AND pp.token_hash=$2 AND pp.source_node_id=$3`, objectID, dbtx.HashToken(token), nodeID).Scan(&read.StoreID, &read.Root, &month, &expires)
		read.Month = month.String
	}
	if errors.Is(err, sql.ErrNoRows) {
		read, expires, err = authorizeLandingRead(ctx, s.db, nodeID, objectID, token)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return read, dbtx.ErrNotFound
	}
	if err != nil {
		return read, err
	}
	if at, parseErr := time.Parse(time.RFC3339Nano, expires); parseErr != nil || !time.Now().Before(at) {
		return read, dbtx.ErrNotFound
	}
	return read, nil
}

func (s *Store) RecordCopy(ctx context.Context, made CopyMade) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var executorID, root, month, state, packSHA, listSHA string
	var packBytes int64
	var projectID sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT c.executor_id,c.root,c.month,c.state,d.pack_bytes,d.pack_sha256,d.manifest_sha256,d.project_scope_id
		FROM object_copies c JOIN data_objects d ON d.id=c.object_id WHERE c.object_id=$1 AND c.store_id=$2 FOR UPDATE OF c`, made.ObjectID, made.StoreID).
		Scan(&executorID, &root, &month, &state, &packBytes, &packSHA, &listSHA, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	switch {
	case executorID != made.ExecutorID:
		return fmt.Errorf("the copy of object %s to %s is executor %s's, not %s's", made.ObjectID, made.StoreID, executorID, made.ExecutorID)
	case !machine.IsObjectPath(made.Path, root, month, made.ObjectID, ""):
		return fmt.Errorf("copy %s of object %s is not <root>/objects/%s/<object id>.tar.zst under %s", made.Path, made.ObjectID, month, root)
	case !machine.IsObjectPath(made.ManifestPath, root, month, made.ObjectID, ".files.tsv"):
		return fmt.Errorf("file list %s of object %s is not beside its copy", made.ManifestPath, made.ObjectID)
	case made.Bytes != packBytes || made.SHA256 != packSHA || made.ManifestSHA256 != listSHA:
		return fmt.Errorf("%w: object %s copied as %d bytes, sha256 %s (list %s); packed as %d bytes, sha256 %s (list %s)",
			ErrCopyMismatch, made.ObjectID, made.Bytes, made.SHA256, made.ManifestSHA256, packBytes, packSHA, listSHA)
	}
	t := dbtx.Now()
	var described *string
	if made.Described {
		described = &t
	}
	if state == "verified" {
		if described != nil {
			if _, err = tx.ExecContext(ctx, `UPDATE object_copies SET described_at=COALESCE(described_at,$1) WHERE object_id=$2 AND store_id=$3`, t, made.ObjectID, made.StoreID); err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	if err := checkTransition(recCopy, state, "verified"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE object_copies SET state='verified',path=$1,manifest_path=$2,token_hash=NULL,token_expires_at=NULL,verified_at=$3,updated_at=$4,described_at=$5 WHERE object_id=$6 AND store_id=$7`,
		made.Path, made.ManifestPath, t, t, described, made.ObjectID, made.StoreID); err != nil {
		return err
	}
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	if err = dbtx.AppendEvent(ctx, tx, "copy_verified", project, "object", made.ObjectID, nil, map[string]any{"store_id": made.StoreID, "path": made.Path, "bytes": made.Bytes, "sha256": made.SHA256}); err != nil {
		return err
	}
	return tx.Commit()
}
