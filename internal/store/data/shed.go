package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const (
	minOtherHosts = 2
	shedBatch     = 50
)

func otherDurableTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, id string) (ids, roots, hosts []string, err error) {
	hostOf, err := nodeHostsTx(ctx, q)
	if err != nil {
		return nil, nil, nil, err
	}
	identities := map[string]string{}
	err = dbtx.EachRow(ctx, q, `SELECT store_id,root_identity FROM store_observations WHERE root_identity IS NOT NULL`, nil, func(rows *sql.Rows) error {
		var storeID, identity string
		if err := rows.Scan(&storeID, &identity); err != nil {
			return err
		}
		identities[storeID] = identity
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}
	for _, d := range declared {
		if same := identities[id]; same != "" && identities[d.ID] == same {
			continue
		}
		if d.Class == machine.StoreDurable && d.ID != id && d.MovedFrom == "" && !d.Drain {
			ids, roots, hosts = append(ids, d.ID), append(roots, d.Root), append(hosts, hostOf(d.Node))
		}
	}
	return ids, roots, hosts, nil
}

const otherHostsSQL = `(SELECT COUNT(DISTINCT n.host) FROM object_copies o
	JOIN unnest(%[2]s::text[],%[3]s::text[],%[4]s::text[]) AS n(store_id,root,host) ON n.store_id=o.store_id AND n.root=o.root
	LEFT JOIN store_observations so ON so.store_id=o.store_id
	WHERE o.object_id=%[1]s AND o.state='verified' AND o.check_problem IS NULL AND COALESCE(so.usable,true)
	AND COALESCE(o.checked_at,o.verified_at)::timestamptz>GREATEST(%[5]s::timestamptz,COALESCE(so.last_unusable_at,'-infinity')::timestamptz))`

const anyTime = "-infinity"

func drainFresh(scrub time.Duration) string {
	return time.Now().UTC().Add(-scrub).Format(time.RFC3339Nano)
}

var ShedMinShort int64 = 1 << 30

func shedOrdersTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, targets []machine.Store, byID map[string]machine.Store, room map[string]int64, scrub time.Duration) ([]CopyOrder, error) {
	all := make([]machine.Store, 0, len(byID))
	for _, d := range byID {
		all = append(all, d)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })
	var out []CopyOrder
	shed := func(s machine.Store, need int, short int64, since string) error {
		ids, roots, hosts, err := otherDurableTx(ctx, tx, all, s.ID)
		if err != nil {
			return err
		}
		return dbtx.EachRow(ctx, tx, `SELECT c.object_id,c.month,c.root,COALESCE(d.pack_bytes,0) FROM object_copies c JOIN data_objects d ON d.id=c.object_id
			WHERE c.store_id=$1 AND c.state='verified' AND d.dropped_at IS NULL
			AND `+fmt.Sprintf(otherHostsSQL, "c.object_id", "$2", "$3", "$4", "$7")+`>=$5
			AND NOT EXISTS(SELECT 1 FROM object_copies r WHERE r.object_id=c.object_id AND r.state='copying' AND (r.source_store_id=c.store_id OR r.source_store_id IS NULL))
			AND NOT EXISTS(SELECT 1 FROM object_placements p WHERE p.object_id=c.object_id AND p.state='fetching' AND p.source_store_id=c.store_id)
			ORDER BY d.pack_bytes DESC,c.verified_at DESC,c.object_id LIMIT $6`, []any{s.ID, ids, roots, hosts, need, shedBatch, since}, func(rows *sql.Rows) error {
			if short <= 0 {
				return nil
			}
			o := CopyOrder{StoreID: s.ID, Shed: true}
			if err := rows.Scan(&o.ObjectID, &o.Month, &o.Root, &o.PackBytes); err != nil {
				return err
			}
			if o.Root != s.Root {
				return nil
			}
			out = append(out, o)
			short -= o.PackBytes
			return nil
		})
	}
	for _, s := range targets {
		if !me.Serves(s, executorID) {
			continue
		}
		dropped, err := dropShedOrdersTx(ctx, tx, s)
		if err != nil {
			return nil, err
		}
		out = append(out, dropped...)
		if short := -room[s.ID]; short > ShedMinShort {
			if err := shed(s, minOtherHosts, short, anyTime); err != nil {
				return nil, err
			}
		}
	}
	for _, s := range all {
		if s.Class != machine.StoreDurable || !s.Drain || !me.Serves(s, executorID) {
			continue
		}
		dropped, err := dropShedOrdersTx(ctx, tx, s)
		if err != nil {
			return nil, err
		}
		out = append(out, dropped...)
		if err := shed(s, 1, math.MaxInt64, drainFresh(scrub)); err != nil {
			return nil, err
		}
	}
	return out, nil
}

var ErrShedRefused = errors.New("copy not to be shed")

func (s *Store) ClaimShed(ctx context.Context, executorID, objectID, storeID string) error {
	return dbtx.ReadFirst(ctx, s.db, func(tx *sql.Tx) error { return s.claimShedTx(ctx, tx, executorID, objectID, storeID) })
}
func (s *Store) claimShedTx(ctx context.Context, tx *sql.Tx, executorID, objectID, storeID string) error {
	var err error
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	served, need, since := false, minOtherHosts, anyTime
	for _, d := range declared {
		if d.Class == machine.StoreDurable && d.MovedFrom == "" && d.ID == storeID {
			served = me.Serves(d, executorID)
			if d.Drain {
				need, since = 1, drainFresh(s.dataPolicy().ScrubInterval)
			}
		}
	}
	ids, roots, hosts, err := otherDurableTx(ctx, tx, declared, storeID)
	if err != nil {
		return err
	}
	if !served {
		return fmt.Errorf("%w: executor %s does not serve durable store %s", ErrShedRefused, executorID, storeID)
	}
	var state string
	var projectID *string
	var dropped, identityKept bool
	err = tx.QueryRowContext(ctx, `SELECT c.state,d.project_scope_id,d.dropped_at IS NOT NULL AND NOT `+sourceWaitsForCopySQL+`,d.manifest IS NOT NULL OR `+projectRemovedSQL+` FROM object_copies c JOIN data_objects d ON d.id=c.object_id WHERE c.object_id=$1 AND c.store_id=$2 FOR UPDATE OF c`,
		objectID, storeID).Scan(&state, &projectID, &dropped, &identityKept)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if state != "verified" {
		return fmt.Errorf("%w: the copy of %s on %s is %s", ErrShedRefused, objectID, storeID, state)
	}
	var count int
	var reading bool
	if err = tx.QueryRowContext(ctx, `SELECT `+fmt.Sprintf(otherHostsSQL, "$1", "$2", "$3", "$4", "$6")+`,
		EXISTS(SELECT 1 FROM object_copies WHERE object_id=$1 AND state='copying' AND (source_store_id=$5 OR source_store_id IS NULL))
		OR EXISTS(SELECT 1 FROM object_placements WHERE object_id=$1 AND state='fetching' AND source_store_id=$5)`,
		objectID, ids, roots, hosts, storeID, since).Scan(&count, &reading); err != nil {
		return err
	}
	switch {
	case dropped && !identityKept:
		return fmt.Errorf("%w: %s is dropped, but its file list is not kept yet (KeepIdentity)", ErrShedRefused, objectID)
	case !dropped && count < need:
		return fmt.Errorf("%w: %s has good copies on %d hosts besides this one, not %d", ErrShedRefused, objectID, count, need)
	}
	if reading {
		return fmt.Errorf("%w: a replica or fetch is reading the copy of %s on %s", ErrShedRefused, objectID, storeID)
	}
	if err := checkTransition(recCopy, state, noRecord); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM object_copies WHERE object_id=$1 AND store_id=$2`, objectID, storeID); err != nil {
		return err
	}
	if err = dbtx.AppendEvent(ctx, tx, "copy_shed", projectID, "object", objectID, nil, map[string]any{"store_id": storeID, "executor_id": executorID, "other_hosts": count, "dropped": dropped}); err != nil {
		return err
	}
	return nil
}
