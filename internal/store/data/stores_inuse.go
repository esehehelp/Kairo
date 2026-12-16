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
