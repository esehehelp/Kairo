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

func CheckStoresInUseTx(ctx context.Context, tx *sql.Tx, changes []StoreChange, _ []machine.Store) error {
	var busy []string
	for _, c := range changes {
		if c.From == nil || c.From.Class != machine.StoreVolatile {
			continue
		}
		if c.To != nil && c.To.Node == c.From.Node && c.To.Root == c.From.Root && c.To.Class == c.From.Class && c.To.Filesystem == c.From.Filesystem {
			continue
		}
		var users []string
		err := dbtx.EachRow(ctx, tx, `SELECT 'attempt '||k.attempt_id FROM attempt_scratch k JOIN attempts a ON a.id=k.attempt_id
			WHERE k.store_id=$1 AND k.state='active' AND a.state NOT IN('quiesced','lost')
			UNION ALL
			SELECT 'run '||o.run_id FROM run_outputs o JOIN attempts a ON a.id=o.last_attempt_id
			WHERE o.store_id=$1 AND o.state='active' AND a.state NOT IN('quiesced','lost')
			ORDER BY 1`, []any{c.Store}, func(rows *sql.Rows) error {
			var who string
			if err := rows.Scan(&who); err != nil {
				return err
			}
			users = append(users, who)
			return nil
		})
		if err != nil {
			return err
		}
		if len(users) == 0 {
			continue
		}
		named := users
		if len(named) > inUseNamed {
			named = append(append([]string(nil), named[:inUseNamed]...), fmt.Sprintf("%d more", len(users)-inUseNamed))
		}
		busy = append(busy, fmt.Sprintf("%s (used by %s)", c.Store, strings.Join(named, ", ")))
	}
	if len(busy) != 0 {
		return fmt.Errorf("%w: a volatile store taken away or moved is used by work still running: %s (apply again once it has ended)", dbtx.ErrMachineConflict, strings.Join(busy, "; "))
	}
	return nil
}
