package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

type DurableListing struct {
	ExecutorID string            `json:"executor_id"`
	StoreID    string            `json:"store_id"`
	Root       string            `json:"root"`
	ListedAt   string            `json:"listed_at"`
	Copies     map[string]string `json:"copies"`
}

type DurableInventory struct {
	Unknown []string `json:"unknown"`
	Missing int      `json:"missing"`
}

const inventoryMissingShare = 0.5

func checkInventoryStoreTx(ctx context.Context, tx *sql.Tx, executorID, storeID, root string) error {
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	for _, d := range declared {
		if d.ID == storeID {
			if d.Class != machine.StoreDurable || d.Root != root || d.MovedFrom != "" || !me.Serves(d, executorID) {
				return fmt.Errorf("store %s is not a durable store at %s that executor %s serves", storeID, root, executorID)
			}
			return nil
		}
	}
	return fmt.Errorf("%w: store %s", dbtx.ErrNotFound, storeID)
}

func (s *Store) InventoryDurable(ctx context.Context, l DurableListing) (DurableInventory, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return DurableInventory{Unknown: []string{}}, err
	}
	defer tx.Rollback()
	out, err := s.inventoryDurableTx(ctx, tx, l)
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

func (s *Store) inventoryDurableTx(ctx context.Context, tx *sql.Tx, l DurableListing) (DurableInventory, error) {
	out := DurableInventory{Unknown: []string{}}
	for id, month := range l.Copies {
		if !machine.ScratchIDValid(id) || !machine.ValidMonth(month) {
			return out, fmt.Errorf("listing of %s: %q in %q is not an object's copy", l.StoreID, id, month)
		}
	}
	var err error
	if err = checkInventoryStoreTx(ctx, tx, l.ExecutorID, l.StoreID, l.Root); err != nil {
		return out, err
	}
	type recorded struct {
		state, updated string
		problem        bool
	}
	records := map[string]recorded{}
	err = dbtx.EachRow(ctx, tx, `SELECT object_id,state,updated_at,check_problem IS NOT NULL FROM object_copies WHERE store_id=$1 AND root=$2`, []any{l.StoreID, l.Root}, func(rows *sql.Rows) error {
		var id string
		var r recorded
		if err := rows.Scan(&id, &r.state, &r.updated, &r.problem); err != nil {
			return err
		}
		records[id] = r
		return nil
	})
	if err != nil {
		return out, err
	}
	for id := range l.Copies {
		if _, ok := records[id]; !ok {
			out.Unknown = append(out.Unknown, id)
		}
	}
	listedAt, err := time.Parse(time.RFC3339Nano, l.ListedAt)
	if err != nil {
		return out, fmt.Errorf("listing of %s: %w", l.StoreID, err)
	}
	verified := 0
	var missing []string
	for id, r := range records {
		if r.state != "verified" {
			continue
		}
		verified++
		if _, listed := l.Copies[id]; !listed && !r.problem {
			updated, err := time.Parse(time.RFC3339Nano, r.updated)
			if err != nil {
				return out, err
			}
			if updated.Before(listedAt) {
				missing = append(missing, id)
			}
		}
	}
	switch {
	case len(missing) == 0:
	case len(l.Copies) == 0 || float64(len(missing)) > inventoryMissingShare*float64(verified):
		return out, fmt.Errorf("listing of %s at %s: %d of %d verified copies not there; not believed (is the store's disk mounted?)", l.StoreID, l.Root, len(missing), verified)
	default:
		t := dbtx.Now()
		for _, id := range missing {
			if _, err = tx.ExecContext(ctx, `UPDATE object_copies SET check_problem=$1,checked_at=$2,updated_at=$3 WHERE object_id=$4 AND store_id=$5 AND state='verified'`,
				"not in the store's directory (inventory at "+l.ListedAt+")", t, t, id, l.StoreID); err != nil {
				return out, err
			}
			if err = dbtx.AppendEvent(ctx, tx, "copy_damaged", nil, "object", id, nil, map[string]any{"store_id": l.StoreID, "problem": "missing", "executor_id": l.ExecutorID}); err != nil {
				return out, err
			}
		}
		out.Missing = len(missing)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE store_observations SET listed_at=$1,listed_copies=$2 WHERE store_id=$3`, l.ListedAt, len(l.Copies), l.StoreID); err != nil {
		return out, err
	}
	return out, nil
}

type AdoptedCopy struct {
	Month       string            `json:"month"`
	Description ObjectDescription `json:"description"`
}

func (s *Store) AdoptCopies(ctx context.Context, executorID, storeID, root string, copies []AdoptedCopy) (int, error) {
	for _, c := range copies {
		d := c.Description
		switch {
		case d.Format != DescriptionFormat:
			return 0, fmt.Errorf("object %s: description format %q, not %q", d.ObjectID, d.Format, DescriptionFormat)
		case !machine.ScratchIDValid(d.ObjectID) || !machine.ValidMonth(c.Month):
			return 0, fmt.Errorf("object %q in month %q is not an object's copy", d.ObjectID, c.Month)
		case d.Kind != ObjectOutput && d.Kind != ObjectScratch && d.Kind != ObjectImport && d.Kind != ObjectRunSnapshot:
			return 0, fmt.Errorf("object %s: unknown kind %q", d.ObjectID, d.Kind)
		case d.Lifecycle != LifecycleDurable:
			return 0, fmt.Errorf("object %s is %s: only durable objects are on durable stores", d.ObjectID, d.Lifecycle)
		case !sha256Hex.MatchString(d.PackSHA256) || !sha256Hex.MatchString(d.ManifestSHA256) || d.PackBytes <= 0:
			return 0, fmt.Errorf("object %s: its description has no pack's size and sha256s", d.ObjectID)
		case len(d.CreatedAt) < 7 || d.CreatedAt[0:4]+d.CreatedAt[5:7] != c.Month:
			return 0, fmt.Errorf("object %s made %q is not of month %s", d.ObjectID, d.CreatedAt, c.Month)
		}
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if err = checkInventoryStoreTx(ctx, tx, executorID, storeID, root); err != nil {
		return 0, err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return 0, err
	}
	rootOf := map[string]string{}
	for _, d := range declared {
		rootOf[d.ID] = d.Root
	}
	t := dbtx.Now()
	adopted := 0
	for _, c := range copies {
		d := c.Description
		var packSHA, listSHA sql.NullString
		var packBytes sql.NullInt64
		err = tx.QueryRowContext(ctx, `SELECT pack_sha256,manifest_sha256,pack_bytes FROM data_objects WHERE id=$1`, d.ObjectID).Scan(&packSHA, &listSHA, &packBytes)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			var projectID, dropped any
			lifecycle := LifecycleDurable
			if d.Project != nil && *d.Project != "" {
				if projectID, err = s.orch.EnsureProject(ctx, tx, *d.Project); err != nil {
					return 0, err
				}
				if err = ProjectRemovingTx(ctx, tx, *d.Project); errors.Is(err, ErrProjectRemoving) {
					lifecycle, dropped = LifecycleTemporal, t
				} else if err != nil {
					return 0, err
				}
			}
			packRoot := rootOf[d.PackedOn]
			if packRoot == "" {
				packRoot = d.SourcePath
			}
			packedAt := t
			if d.PackedAt != nil {
				packedAt = *d.PackedAt
			}
			if err := checkAdopted(); err != nil {
				return 0, err
			}
			result, err := tx.ExecContext(ctx, `INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,content_bytes,files,skipped,pack_bytes,pack_sha256,manifest_sha256,
				created_at,updated_at,packed_at,source_state,source_reason,name,lifecycle,dropped_at)
				VALUES($1,$2,$3,$4,$5,$6,$7,$8,'packed',$9,$10,0,$11,$12,$13,$14,$15,$16,'kept',$17,$18,$19,$20) ON CONFLICT DO NOTHING`,
				d.ObjectID, d.Kind, d.SourceID, d.PackedOn, executorID, packRoot, d.SourcePath, projectID, d.ContentBytes, d.Files, d.PackBytes, d.PackSHA256, d.ManifestSHA256,
				d.CreatedAt, t, packedAt, "adopted from durable store "+storeID+" (its records were lost)", d.Name, lifecycle, dropped)
			if err != nil {
				return 0, err
			}
			if n, _ := result.RowsAffected(); n == 0 {
				return 0, fmt.Errorf("object %s: another object is recorded for its source %s on %s", d.ObjectID, d.SourceID, d.PackedOn)
			}
		case err != nil:
			return 0, err
		case packSHA.String != d.PackSHA256 || listSHA.String != d.ManifestSHA256 || packBytes.Int64 != d.PackBytes:
			return 0, fmt.Errorf("object %s: the copy on %s is not the object recorded (pack %s, %d bytes; recorded %s, %d bytes)", d.ObjectID, storeID, d.PackSHA256, d.PackBytes, packSHA.String, packBytes.Int64)
		}
		path := strings.TrimRight(root, `/\`) + "/objects/" + c.Month + "/" + d.ObjectID + ".tar.zst"
		if err := checkMade(recCopy, "verified"); err != nil {
			return 0, err
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,path,manifest_path,created_at,updated_at,verified_at,described_at)
			VALUES($1,$2,$3,$4,$5,'verified',$6,$7,$8,$9,$10,$11) ON CONFLICT(object_id,store_id) DO NOTHING`,
			d.ObjectID, storeID, executorID, root, c.Month, path, path+".files.tsv", t, t, t, t)
		if err != nil {
			return 0, err
		}
		if n, _ := result.RowsAffected(); n == 0 {
			continue
		}
		var project *string
		if err = tx.QueryRowContext(ctx, `SELECT project_scope_id FROM data_objects WHERE id=$1`, d.ObjectID).Scan(&project); err != nil {
			return 0, err
		}
		if err = dbtx.AppendEvent(ctx, tx, "copy_adopted", project, "object", d.ObjectID, nil, map[string]any{"store_id": storeID, "executor_id": executorID}); err != nil {
			return 0, err
		}
		adopted++
	}
	return adopted, tx.Commit()
}
