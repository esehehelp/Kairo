package store

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

type planStore struct {
	id, filesystem string
	lastResort     bool
	usable         bool
}

func (m *planModel) loadWorkStores(ctx context.Context, tx *sql.Tx) error {
	declared, err := data.DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	durable := map[[2]string]bool{}
	m.storeFilesystems = map[[2]string]bool{}
	for _, d := range declared {
		m.storeFilesystems[[2]string{d.Node, d.Filesystem}] = true
		if d.Class == machine.StoreDurable {
			durable[[2]string{d.Node, d.Filesystem}] = true
		}
	}
	usable := map[string]bool{}
	err = eachRow(ctx, tx, `SELECT store_id,observed_at FROM store_observations WHERE usable`, nil, func(rows *sql.Rows) error {
		var id, at string
		if err := rows.Scan(&id, &at); err != nil {
			return err
		}
		if t, err := time.Parse(time.RFC3339Nano, at); err == nil && m.stamp.Sub(t) <= data.StoreStaleAfter {
			usable[id] = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	m.workStores = map[string][]planStore{}
	for _, d := range declared {
		if d.Class != machine.StoreVolatile || d.MovedFrom != "" {
			continue
		}
		m.workStores[d.Node] = append(m.workStores[d.Node], planStore{id: d.ID, filesystem: d.Filesystem, lastResort: durable[[2]string{d.Node, d.Filesystem}], usable: usable[d.ID]})
	}
	for node := range m.workStores {
		sort.Slice(m.workStores[node], func(i, j int) bool { return m.workStores[node][i].id < m.workStores[node][j].id })
	}
	m.caches = map[string]map[string]int64{}
	return eachRow(ctx, tx, `SELECT project_scope_id,store_id,COALESCE(bytes,0) FROM project_caches WHERE state='present'`, nil, func(rows *sql.Rows) error {
		var project, store string
		var bytes int64
		if err := rows.Scan(&project, &store, &bytes); err != nil {
			return err
		}
		if m.caches[project] == nil {
			m.caches[project] = map[string]int64{}
		}
		m.caches[project][store] += bytes
		return nil
	})
}

func storeUnnamedTx(ctx context.Context, tx *sql.Tx, ids []string) (map[string]bool, error) {
	unnamed := map[string]bool{}
	err := eachRow(ctx, tx, `SELECT id FROM execution_requests WHERE id=ANY($1::text[]) AND store_id IS NULL`, []any{ids}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		unnamed[id] = true
		return nil
	})
	return unnamed, err
}

type storeOption struct {
	store planStore
	key   capKey
	row   planCapacity
	room  int64
	home  bool
	cache int64
	need  int64
}

const (
	cacheRoomShare  = 0.1
	cacheRoomFactor = 2
)

func (a storeOption) roomComparable(b storeOption) bool {
	if a.room <= 0 || b.room <= 0 {
		return a.room == b.room
	}
	tighter, roomier := a, b
	if b.room < a.room {
		tighter, roomier = b, a
	}
	takes := float64(tighter.need) / float64(tighter.room)
	elsewhere := float64(roomier.need) / float64(roomier.room)
	return takes < cacheRoomShare || takes < cacheRoomFactor*elsewhere
}

func (a storeOption) before(b storeOption) bool {
	switch {
	case a.home != b.home:
		return a.home
	case a.store.usable != b.store.usable:
		return a.store.usable
	case a.store.lastResort != b.store.lastResort:
		return !a.store.lastResort
	case a.cache != b.cache && max(a.cache, b.cache) >= a.need && a.roomComparable(b):
		return a.cache > b.cache
	case a.room != b.room:
		return a.room > b.room
	}
	return a.store.id < b.store.id
}

func (m *planModel) thinPoolOf(key capKey, row planCapacity) (capKey, planCapacity, bool) {
	if row.thinPool == "" {
		return capKey{}, planCapacity{}, false
	}
	poolKey := capKey{key.node, "disk", thinPoolPrefix + row.thinPool}
	if poolKey == key {
		return capKey{}, planCapacity{}, false
	}
	poolRow, ok := m.capacity[poolKey]
	return poolKey, poolRow, ok
}

func (m *planModel) chooseStore(f *planFit, node string, demand planDemand, ov planOverlay, freed func(string) bool) {
	var need, minFree int64
	for _, c := range demand.capacity {
		if c.kind == "disk" && c.filesystem == "" {
			need += c.quantity
			minFree = max(minFree, c.minFreeAfter)
		}
	}
	stores := m.workStores[node]
	if demand.homeNode == node && demand.homeStore != "" {
		var home []planStore
		for _, s := range stores {
			if s.id == demand.homeStore {
				home = append(home, s)
			}
		}
		stores = home
	}
	required := need > 0 || demand.container
	if len(stores) == 0 {
		if required || demand.homeNode == node && demand.homeStore != "" {
			f.fail("insufficient_disk", fmt.Sprintf("%s: no usable volatile store to hold its scratch and output", node), false)
		}
		return
	}
	var best *storeOption
	var short []string
	staleOnly := true
	sawStale := false
	for _, s := range stores {
		key := capKey{node, "disk", s.filesystem}
		row, registered := m.capacity[key]
		available, known := int64(0), false
		if registered {
			available, known = m.available(key, row, freed)
		}
		if !s.usable && required {
			staleOnly = false
			short = append(short, fmt.Sprintf("%s: not reported usable by its executor", s.id))
			continue
		}
		room, kept := int64(-1), int64(0)
		toBring := m.raws.Missing(s.id, demand.streams)
		rawShort := m.rawShort(s.id, toBring)
		if known {
			kept = max(minFree, m.watermark(row)) + m.growthOf(row)
			room = available - ov.capacity[key] - f.chosen(key) - kept - rawShort
		} else if required {
			if secs, stale := m.staleSeconds(key); stale {
				sawStale = true
				short = append(short, fmt.Sprintf("%s: filesystem %s observation %d s old", s.id, s.filesystem, secs))
			} else {
				staleOnly = false
				short = append(short, fmt.Sprintf("%s: its filesystem %s is not observed", s.id, s.filesystem))
			}
			continue
		}
		if known && room < need {
			staleOnly = false
			message := fmt.Sprintf("%s: %s free on %s after the %s kept free there (%s of it for the last hour's writes), %s needed", s.id, formatBytes(max(0, room)), s.filesystem, formatBytes(kept), formatBytes(row.growth), formatBytes(need))
			if rawShort > 0 {
				message += fmt.Sprintf("; %s more than it could evict is kept for stream files not there yet (%s of them this execution's)", formatBytes(rawShort), formatBytes(toBring))
			}
			short = append(short, message)
			continue
		}
		reserveKey, reserveRow := key, row
		if poolKey, poolRow, pooled := m.thinPoolOf(key, row); pooled {
			poolAvailable, poolKnown := m.available(poolKey, poolRow, freed)
			if !poolKnown {
				if secs, stale := m.staleSeconds(poolKey); stale {
					sawStale = true
					short = append(short, fmt.Sprintf("%s: thin pool %s under %s observation %d s old", s.id, poolKey.filesystem, s.filesystem, secs))
				} else {
					staleOnly = false
					short = append(short, fmt.Sprintf("%s: the thin pool %s under %s is not observed", s.id, poolKey.filesystem, s.filesystem))
				}
				continue
			}
			poolKept := minFree + m.growthOf(poolRow)
			poolRoom := poolAvailable - ov.capacity[poolKey] - f.chosen(poolKey) - poolKept - rawShort
			if poolRoom < need {
				staleOnly = false
				short = append(short, fmt.Sprintf("%s: %s free in the thin pool %s under %s after the %s kept free there, %s needed", s.id, formatBytes(max(0, poolRoom)), poolKey.filesystem, s.filesystem, formatBytes(poolKept), formatBytes(need)))
				continue
			}
			room = min(room, poolRoom)
			reserveKey, reserveRow = poolKey, poolRow
		}
		o := storeOption{store: s, key: reserveKey, row: reserveRow, room: room, home: s.id == demand.homeStore && node == demand.homeNode, cache: m.caches[demand.project][s.id], need: need}
		if best == nil || o.before(*best) {
			best = &o
		}
	}
	if best == nil {
		reason := "insufficient_disk"
		if sawStale && staleOnly {
			reason = "stale_observation"
		}
		f.fail(reason, fmt.Sprintf("%s: no volatile store has room (%s)", node, strings.Join(short, "; ")), false)
		return
	}
	f.store = best.store.id
	if need > 0 {
		f.capacity = append(f.capacity, planCapacityChoice{resourceID: best.row.resourceID, key: best.key, quantity: need})
	}
}

func (m *planModel) lacksWorkStore(node string, demand planDemand) bool {
	if !demand.chooseStore {
		return false
	}
	var need int64
	for _, c := range demand.capacity {
		if c.kind == "disk" && c.filesystem == "" {
			need += c.quantity
		}
	}
	stores := m.workStores[node]
	if demand.homeNode == node && demand.homeStore != "" {
		stores = slices.DeleteFunc(slices.Clone(stores), func(s planStore) bool { return s.id != demand.homeStore })
	}
	return len(stores) == 0 && (need > 0 || demand.container || demand.homeNode == node && demand.homeStore != "")
}
