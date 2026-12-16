package data

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const inUseNamed = 5

func volatileLetGo(c StoreChange) bool {
	if c.From == nil || c.From.Class != machine.StoreVolatile {
		return false
	}
	return c.To == nil || c.To.Node != c.From.Node || c.To.Root != c.From.Root || c.To.Class != c.From.Class || c.To.Filesystem != c.From.Filesystem
}

func namedUpTo(users []string) string {
	named := users
	if len(named) > inUseNamed {
		named = append(append([]string(nil), named[:inUseNamed]...), fmt.Sprintf("%d more", len(users)-inUseNamed))
	}
	return strings.Join(named, ", ")
}

func CheckStoresLetGoTx(ctx context.Context, tx *sql.Tx, changes []StoreChange, stores []machine.Store, hint string) error {
	var held []string
	for _, c := range changes {
		if !volatileLetGo(c) {
			continue
		}
		var scratch []string
		err := dbtx.EachRow(ctx, tx, `SELECT 'attempt '||k.attempt_id||CASE WHEN k.state='kept' THEN '' ELSE ' (not yet settled)' END FROM attempt_scratch k JOIN attempts a ON a.id=k.attempt_id
			WHERE k.store_id=$1 AND (k.state='kept' OR k.state='active' AND a.state IN('quiesced','lost')) ORDER BY k.attempt_id`, []any{c.Store}, func(rows *sql.Rows) error {
			var who string
			if err := rows.Scan(&who); err != nil {
				return err
			}
			scratch = append(scratch, who)
			return nil
		})
		if err != nil {
			return err
		}
		if len(scratch) != 0 {
			held = append(held, fmt.Sprintf("%s holds the kept scratch of %s", c.Store, namedUpTo(scratch)))
		}
		left := false
		for _, s := range stores {
			if s.Node == c.From.Node && s.Class == machine.StoreVolatile {
				left = true
			}
		}
		if left {
			continue
		}
		var enabled bool
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT enabled FROM nodes WHERE id=$1),FALSE)`, c.From.Node).Scan(&enabled); err != nil {
			return err
		}
		if enabled {
			held = append(held, fmt.Sprintf("%s is node %s's last volatile store", c.Store, c.From.Node))
		}
	}
	if len(held) != 0 {
		return fmt.Errorf("%w: a volatile store would be let go: %s (%s)", dbtx.ErrMachineConflict, strings.Join(held, "; "), hint)
	}
	return nil
}

func VolatileLetGo(c StoreChange) bool { return volatileLetGo(c) }

func StoreUsersTx(ctx context.Context, tx *sql.Tx, storeID string) ([]string, error) {
	var users []string
	err := dbtx.EachRow(ctx, tx, `SELECT 'attempt '||k.attempt_id FROM attempt_scratch k JOIN attempts a ON a.id=k.attempt_id
		WHERE k.store_id=$1 AND k.state='active' AND a.state NOT IN('quiesced','lost')
		UNION ALL
		SELECT 'run '||o.run_id FROM run_outputs o JOIN attempts a ON a.id=o.last_attempt_id
		WHERE o.store_id=$1 AND o.state='active' AND a.state NOT IN('quiesced','lost')
		UNION ALL
		SELECT 'lease '||l.id FROM leases l WHERE l.store_id=$1 AND l.state IN`+dbtx.LiveLeaseStates+`
		AND NOT EXISTS(SELECT 1 FROM attempt_scratch k WHERE k.attempt_id=l.attempt_id AND k.store_id=$1 AND k.state='active')
		ORDER BY 1`, []any{storeID}, func(rows *sql.Rows) error {
		var who string
		if err := rows.Scan(&who); err != nil {
			return err
		}
		users = append(users, who)
		return nil
	})
	return users, err
}

func NamedUpTo(users []string) string { return namedUpTo(users) }

func CheckStoresKeepTheirNodeTx(ctx context.Context, tx *sql.Tx, changes []StoreChange) error {
	var held []string
	for _, c := range changes {
		if c.To == nil || c.From != nil && c.From.Node == c.To.Node {
			continue
		}
		var nodes []string
		err := dbtx.EachRow(ctx, tx, `SELECT DISTINCT x.node_id FROM data_objects d JOIN executors x ON x.id=d.executor_id
			WHERE d.store_id=$1 AND x.node_id<>$2 AND (d.source_state IN('present','deleting','evicting')
				OR d.source_state='kept' AND (d.kind IN('output','scratch') OR d.kind='import' AND d.delete_source) OR d.pack_path IS NOT NULL AND `+goneImportSQL+`) ORDER BY 1`,
			[]any{c.Store, c.To.Node}, func(rows *sql.Rows) error {
				var node string
				if err := rows.Scan(&node); err != nil {
					return err
				}
				nodes = append(nodes, node)
				return nil
			})
		if err != nil {
			return err
		}
		if len(nodes) > 0 {
			held = append(held, fmt.Sprintf("%s (data on it is recorded for node %s)", c.Store, strings.Join(nodes, ", ")))
		}
	}
	if len(held) != 0 {
		return fmt.Errorf("%w: a store id declared on another node still has data left by the node that had it: %s (name the store another way, or settle that data first: kairo data forget --store once no node declares it)", dbtx.ErrMachineConflict, strings.Join(held, "; "))
	}
	return nil
}

func CheckStoresInUseTx(ctx context.Context, tx *sql.Tx, changes []StoreChange, _ []machine.Store) error {
	var busy []string
	for _, c := range changes {
		if !volatileLetGo(c) {
			continue
		}
		users, err := StoreUsersTx(ctx, tx, c.Store)
		if err != nil {
			return err
		}
		if len(users) == 0 {
			continue
		}
		busy = append(busy, fmt.Sprintf("%s (used by %s)", c.Store, namedUpTo(users)))
	}
	if len(busy) != 0 {
		return fmt.Errorf("%w: a volatile store taken away or moved is used by work still running: %s (apply again once it has ended)", dbtx.ErrMachineConflict, strings.Join(busy, "; "))
	}
	return nil
}
