package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

func checkStoreMove(from machine.Store, existed bool, to *machine.Store) error {
	key := machine.StoreRootKey
	if existed && from.MovedFrom != "" {
		if key(to.Root) != key(from.Root) {
			return fmt.Errorf("%w: store %s is being moved from %s to %s: declare another root once it has moved", dbtx.ErrMachineConflict, to.ID, from.MovedFrom, from.Root)
		}
		if to.MovedFrom != "" && key(to.MovedFrom) != key(from.MovedFrom) {
			return fmt.Errorf("%w: store %s is being moved from %s, not from %s", dbtx.ErrMachineConflict, to.ID, from.MovedFrom, to.MovedFrom)
		}
		to.MovedFrom = from.MovedFrom
		return nil
	}
	if to.MovedFrom == "" {
		return nil
	}
	switch {
	case !existed:
		return fmt.Errorf("store %s: moved_from %s: the store is not declared yet, so nothing of it is anywhere to move", to.ID, to.MovedFrom)
	case key(to.Root) == key(from.Root):
		to.MovedFrom = ""
		return nil
	case key(to.MovedFrom) != key(from.Root):
		return fmt.Errorf("store %s: moved_from %s is not where the store is (%s)", to.ID, to.MovedFrom, from.Root)
	}
	same := from
	same.Root, same.MovedFrom, same.Filesystem = to.Root, to.MovedFrom, to.Filesystem
	if !sameStore(same, *to) {
		return fmt.Errorf("store %s: a store being moved changes nothing but its root and filesystem (apply its other changes before or after)", to.ID)
	}
	return nil
}

func storeMoveWait(ctx context.Context, q dbtx.Queryer, d machine.Store) (string, error) {
	from := machine.StoreRootKey(d.MovedFrom)
	var parts []string
	var leased int
	if err := q.QueryRowContext(ctx, `SELECT COUNT(DISTINCT l.id) FROM leases l JOIN execution_requests e ON e.id=l.execution_id
		WHERE l.state IN('reserved','prepared','active','releasing','revocation_requested','stale')
		AND (e.store_id=$1 OR l.store_id=$1 OR EXISTS(SELECT 1 FROM attempts a JOIN attempt_scratch k ON k.attempt_id=a.id WHERE a.execution_id=e.id AND k.store_id=$1))`, d.ID).Scan(&leased); err != nil {
		return "", err
	}
	if leased != 0 {
		parts = append(parts, fmt.Sprintf("%d execution(s) using it hold a lease (running, starting, or lost and not reconciled)", leased))
	}
	for _, check := range []struct{ what, query string }{
		{"scratch directories being deleted", `SELECT root FROM attempt_scratch WHERE store_id=$1 AND state='deleting'`},
		{"objects being packed, deleted, evicted or packed for transfer there", `SELECT root FROM data_objects WHERE store_id=$1 AND (state='packing' OR source_state IN('deleting','evicting') OR transfer_state IN('packing','dropping'))`},
		{"copies being made there", `SELECT root FROM object_copies WHERE store_id=$1 AND state='copying'`},
		{"objects being brought there or evicted", `SELECT root FROM object_placements WHERE store_id=$1 AND state IN('fetching','evicting')`},
		{"objects being fetched from it", `SELECT source_root FROM object_placements WHERE source_store_id=$1 AND state='fetching'`},
		{"raw files being evicted there", `SELECT root FROM raw_placements WHERE store_id=$1 AND state='evicting'`},
	} {
		n := 0
		err := dbtx.EachRow(ctx, q, check.query, []any{d.ID}, func(rows *sql.Rows) error {
			var root sql.NullString
			if err := rows.Scan(&root); err != nil {
				return err
			}
			if root.Valid && machine.StoreRootKey(root.String) == from {
				n++
			}
			return nil
		})
		if err != nil {
			return "", err
		}
		if n != 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, check.what))
		}
	}
	return strings.Join(parts, "; "), nil
}

func StoresBeingMoved(declared []machine.Store) map[string]machine.Store {
	out := map[string]machine.Store{}
	for _, d := range declared {
		if d.MovedFrom != "" {
			out[d.ID] = d
		}
	}
	return out
}

func StoreBeingMovedTx(ctx context.Context, tx *sql.Tx, storeID string) (string, error) {
	if storeID == "" {
		return "", nil
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return "", err
	}
	if d, ok := StoresBeingMoved(declared)[storeID]; ok {
		return fmt.Sprintf("store %s is being moved from %s to %s", d.ID, d.MovedFrom, d.Root), nil
	}
	return "", nil
}

func completeStoreMoveTx(ctx context.Context, tx *sql.Tx, declared machine.Store) error {
	from, to := declared.MovedFrom, declared.Root
	rebased := 0
	for _, table := range []struct {
		name, key, store string
		columns          []string
	}{
		{"attempt_scratch", "attempt_id", "store_id", []string{"root", "path"}},
		{"run_outputs", "run_id", "store_id", []string{"root", "path"}},
		{"data_objects", "id", "store_id", []string{"root", "source_path", "pack_path", "manifest_path"}},
		{"object_copies", "object_id||'/'||store_id", "store_id", []string{"root", "path", "manifest_path"}},
		{"object_placements", "object_id||'/'||store_id", "store_id", []string{"root", "path"}},
		{"object_placements", "object_id||'/'||store_id", "source_store_id", []string{"source_root"}},
		{"raw_placements", "sha256||'/'||store_id", "store_id", []string{"root"}},
	} {
		type change struct {
			key    string
			values []any
		}
		var changes []change
		err := dbtx.EachRow(ctx, tx, `SELECT `+table.key+`,`+strings.Join(table.columns, ",")+` FROM `+table.name+` WHERE `+table.store+`=$1`, []any{declared.ID}, func(rows *sql.Rows) error {
			values := make([]sql.NullString, len(table.columns))
			dest := []any{new(string)}
			for i := range values {
				dest = append(dest, &values[i])
			}
			if err := rows.Scan(dest...); err != nil {
				return err
			}
			if !values[0].Valid || machine.StoreRootKey(values[0].String) != machine.StoreRootKey(from) {
				return nil
			}
			c := change{key: *dest[0].(*string)}
			for i, v := range values {
				switch {
				case i == 0:
					c.values = append(c.values, to)
				case !v.Valid:
					c.values = append(c.values, nil)
				default:
					p, ok := machine.RebasePath(v.String, from, to)
					if !ok {
						p = v.String
					}
					c.values = append(c.values, p)
				}
			}
			changes = append(changes, c)
			return nil
		})
		if err != nil {
			return err
		}
		set := make([]string, len(table.columns))
		for i, column := range table.columns {
			set[i] = fmt.Sprintf("%s=$%d", column, i+1)
		}
		statement := `UPDATE ` + table.name + ` SET ` + strings.Join(set, ",") + fmt.Sprintf(` WHERE %s=$%d AND %s=$%d`, table.key, len(table.columns)+1, table.store, len(table.columns)+2)
		for _, c := range changes {
			if _, err := tx.ExecContext(ctx, statement, append(c.values, c.key, declared.ID)...); err != nil {
				return fmt.Errorf("rebase %s %s: %w", table.name, c.key, err)
			}
		}
		rebased += len(changes)
	}
	if declared.Class == machine.StoreDurable {
		if _, err := tx.ExecContext(ctx, `UPDATE store_observations SET last_unusable_at=$1 WHERE store_id=$2`, dbtx.Now(), declared.ID); err != nil {
			return err
		}
	}
	declared.MovedFrom, declared.MoveWait, declared.MoveIdentity = "", "", ""
	body, err := json.Marshal(declared)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE machine_stores SET declaration_json=$1 WHERE id=$2`, string(body), declared.ID); err != nil {
		return err
	}
	return dbtx.AppendEvent(ctx, tx, "store_moved", nil, "store", declared.ID, nil, map[string]any{"from": from, "to": to, "records": rebased})
}

func (s *Store) completeStoreMove(ctx context.Context, obs StoreObservation) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var body string
	err = tx.QueryRowContext(ctx, `SELECT declaration_json FROM machine_stores WHERE id=$1 FOR UPDATE`, obs.StoreID).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	var declared machine.Store
	if err = json.Unmarshal([]byte(body), &declared); err != nil {
		return fmt.Errorf("stored store declaration: %w", err)
	}
	if declared.MovedFrom == "" || !obs.Usable || obs.Root != declared.Root ||
		machine.StoreRootKey(obs.MovedFrom) != machine.StoreRootKey(declared.MovedFrom) {
		return nil
	}
	if wait, err := storeMoveWait(ctx, tx, declared); err != nil {
		return err
	} else if wait != "" {
		return fmt.Errorf("%w: store %s was moved from %s while %s", dbtx.ErrMachineConflict, declared.ID, declared.MovedFrom, wait)
	}
	if err = completeStoreMoveTx(ctx, tx, declared); err != nil {
		return err
	}
	return tx.Commit()
}
