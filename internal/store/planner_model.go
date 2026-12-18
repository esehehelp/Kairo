package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/selectors"
)

func loadPlanModel(ctx context.Context, tx *sql.Tx, policy SchedulingPolicy, callerID string) (*planModel, error) {
	m := &planModel{
		stamp: time.Now().UTC(), policy: policy, gpus: map[string][]planGPU{}, devices: map[string]*planDevice{},
		capacity: map[capKey]planCapacity{}, stale: map[capKey]time.Duration{}, leases: map[string]*planLease{}, lowDisk: map[string][]string{},
		labels: map[string]string{}, portHolders: map[string]string{}, ramTracked: map[string]bool{},
	}
	if err := m.loadExecutors(ctx, tx, callerID); err != nil {
		return nil, err
	}
	if err := m.loadGoing(ctx, tx); err != nil {
		return nil, err
	}
	err := tx.QueryRowContext(ctx, `SELECT q.id FROM coordination_scopes q JOIN coordination_scopes p ON p.id=q.parent_id
		WHERE q.kind='queue' AND q.external_key=$1 AND p.kind='project' AND p.external_key=$2`, BenchQueue, BenchProject).Scan(&m.benchQueue)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err := m.loadResources(ctx, tx); err != nil {
		return nil, err
	}
	if err := m.loadLeases(ctx, tx); err != nil {
		return nil, err
	}
	var scopes []string
	for _, l := range m.leases {
		scopes = append(scopes, l.projectID, l.label)
	}
	if err := m.loadLabels(ctx, tx, scopes); err != nil {
		return nil, err
	}
	for _, l := range m.leases {
		l.label = m.labels[l.label]
	}
	m.findLowDisk()
	if m.engineFailing, err = failingEnginesTx(ctx, tx); err != nil {
		return nil, err
	}
	m.nodeEngineFailing = map[string]string{}
	healthy := map[string]bool{}
	for _, e := range m.executors {
		if problem := m.engineFailing[e.id]; problem == "" {
			healthy[e.nodeID] = true
		} else if m.nodeEngineFailing[e.nodeID] == "" {
			m.nodeEngineFailing[e.nodeID] = problem
		}
	}
	for node := range healthy {
		delete(m.nodeEngineFailing, node)
	}
	if err := m.findMovingStores(ctx, tx); err != nil {
		return nil, err
	}
	if err := m.loadWorkStores(ctx, tx); err != nil {
		return nil, err
	}
	if err := m.loadStored(ctx, tx); err != nil {
		return nil, err
	}
	m.countStored()
	if err := m.loadRawRoom(ctx, tx); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *planModel) loadStored(ctx context.Context, tx *sql.Tx) error {
	held, err := data.AttemptStoreBytesTx(ctx, tx, m.stamp)
	if err != nil {
		return err
	}
	for _, l := range m.leases {
		if bytes, ok := held[l.attemptID][l.storeID]; ok && l.attemptID != "" && l.storeID != "" {
			l.stored = sql.NullInt64{Int64: bytes, Valid: true}
		}
	}
	return nil
}

func (m *planModel) findMovingStores(ctx context.Context, tx *sql.Tx) error {
	declared, err := data.DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	usable := map[string]bool{}
	moving := map[string][]string{}
	for _, d := range declared {
		if reserve, ok := m.engineNodes[d.Node]; ok && d.Containers && d.Class == machine.StoreVolatile && d.MovedFrom == "" && m.rootPools[d.Node].filesystem == "" {
			if m.rootPools == nil {
				m.rootPools = map[string]rootPool{}
			}
			m.rootPools[d.Node] = rootPool{filesystem: d.Filesystem, reserve: reserve}
		}
		if d.Class != machine.StoreVolatile {
			continue
		}
		if d.MovedFrom == "" {
			usable[d.Node] = true
			continue
		}
		moving[d.Node] = append(moving[d.Node], fmt.Sprintf("%s from %s to %s", d.ID, d.MovedFrom, d.Root))
	}
	m.storeMoving = map[string]string{}
	for node, stores := range moving {
		if !usable[node] {
			sort.Strings(stores)
			m.storeMoving[node] = node + ": its volatile store is being moved (" + strings.Join(stores, "; ") + "), and an attempt gets no scratch nor output directory until it is done"
		}
	}
	return nil
}

func (m *planModel) loadLabels(ctx context.Context, tx *sql.Tx, scopeIDs []string) error {
	var missing []string
	for _, scopeID := range scopeIDs {
		if _, ok := m.labels[scopeID]; !ok && scopeID != "" {
			m.labels[scopeID] = ""
			missing = append(missing, scopeID)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return eachRow(ctx, tx, `SELECT id,external_key FROM coordination_scopes WHERE id=ANY($1::text[])`, []any{missing}, func(rows *sql.Rows) error {
		var scopeID, name string
		if err := rows.Scan(&scopeID, &name); err != nil {
			return err
		}
		m.labels[scopeID] = name
		return nil
	})
}

func (m *planModel) loadExecutors(ctx context.Context, tx *sql.Tx, callerID string) error {
	rows, err := tx.QueryContext(ctx, `SELECT x.id,x.node_id,x.attributes_json,n.attributes_json,x.last_seen_at FROM executors x JOIN nodes n ON n.id=x.node_id
		WHERE x.enabled AND n.enabled AND NOT EXISTS(SELECT 1 FROM node_quarantines q WHERE q.node_id IN(x.node_id,'*'))
		ORDER BY x.id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var e planExecutor
		var seen sql.NullString
		if err = rows.Scan(&e.id, &e.nodeID, &e.attributes, &e.nodeAttributes, &seen); err != nil {
			return err
		}
		if e.id != callerID && seen.Valid {
			if at, parseErr := time.Parse(time.RFC3339Nano, seen.String); parseErr == nil && m.stamp.Sub(at) > executorLiveWindow {
				m.unheard = append(m.unheard, unheardExecutor{planExecutor: e, at: at})
				continue
			}
		}
		m.executors = append(m.executors, e)
		var attrs map[string]any
		if json.Unmarshal([]byte(e.attributes), &attrs) == nil {
			pool, _ := attrs[rootPoolAttribute].(string)
			reserve, _ := strconv.ParseInt(fmt.Sprint(attrs[rootReserveAttribute]), 10, 64)
			if pool != "" && reserve > 0 {
				if m.rootPools == nil {
					m.rootPools = map[string]rootPool{}
				}
				m.rootPools[e.nodeID] = rootPool{filesystem: pool, reserve: reserve}
			}
			if attrs[runtimeAttribute] == wslcRuntime || attrs[runtimeAttribute] == incusRuntime && pool == "" {
				if m.engineNodes == nil {
					m.engineNodes = map[string]int64{}
				}
				if reserve <= 0 {
					reserve = defaultEngineReserve
				}
				m.engineNodes[e.nodeID] = reserve
			}
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	rows.Close()
	m.routing, m.reach = map[string]bool{}, map[[2]string]bool{}
	if err := eachRow(ctx, tx, `SELECT node_id FROM fabric_nodes WHERE routing`, nil, func(rows *sql.Rows) error {
		var node string
		if err := rows.Scan(&node); err != nil {
			return err
		}
		m.routing[node] = true
		return nil
	}); err != nil {
		return err
	}
	ways := map[[2]string]int{}
	err = eachRow(ctx, tx, `SELECT l.src_node,l.dst_node,l.handshake_at FROM fabric_links l
		JOIN fabric_nodes a ON a.node_id=l.src_node AND a.routing JOIN fabric_nodes b ON b.node_id=l.dst_node AND b.routing
		WHERE l.handshake_at IS NOT NULL`, nil, func(rows *sql.Rows) error {
		var src, dst, at string
		if err := rows.Scan(&src, &dst, &at); err != nil {
			return err
		}
		if t, err := time.Parse(time.RFC3339Nano, at); err == nil && m.stamp.Sub(t) < handshakeFresh {
			ways[fabricPair(src, dst)]++
		}
		return nil
	})
	for pair, n := range ways {
		m.reach[pair] = n == 2
	}
	if err != nil {
		return err
	}
	return m.loadLinkEvidence(ctx, tx)
}

func (m *planModel) loadResources(ctx context.Context, tx *sql.Tx) error {
	growths, err := data.DiskGrowthsTx(ctx, tx, m.stamp)
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT ri.id,ri.node_id,ri.kind,ri.stable_identity,o.observed_at,o.valid_until,o.total_bytes,o.free_bytes,
		ri.kind<>'gpu' OR `+declaredGPUFilter+`,CASE WHEN ri.kind IN('ram','disk') THEN o.evidence_json END,
		CASE WHEN ri.kind='gpu' THEN COALESCE(NULLIF(ri.attributes_json,'')::jsonb->>'compute_capability','') ELSE '' END
		FROM resource_instances ri
		LEFT JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=ri.id ORDER BY id DESC LIMIT 1)
		WHERE ri.admin_state='enabled' AND ri.kind IN('gpu','cpu','ram','disk') ORDER BY ri.id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var resourceID, nodeID, kind, identity string
		var observed, valid sql.NullString
		var total, free sql.NullInt64
		var declared bool
		var evidence sql.NullString
		var cc string
		if err = rows.Scan(&resourceID, &nodeID, &kind, &identity, &observed, &valid, &total, &free, &declared, &evidence, &cc); err != nil {
			return err
		}
		fresh := false
		if deadline, parseErr := time.Parse(time.RFC3339Nano, valid.String); valid.Valid && parseErr == nil && deadline.After(m.stamp) {
			fresh = true
		}
		if kind == "gpu" {
			if !declared {
				continue
			}
			m.gpus[nodeID] = append(m.gpus[nodeID], planGPU{id: resourceID, nodeID: nodeID, device: identity, cc: cc, fresh: fresh, total: total, free: free})
			if m.devices[identity] == nil {
				m.devices[identity] = &planDevice{}
			}
			continue
		}
		filesystem := ""
		if kind == "disk" {
			filesystem = identity
		}
		if kind == "ram" {
			m.ramTracked[nodeID] = true
		}
		key := capKey{nodeID, kind, filesystem}
		if _, seen := m.capacity[key]; seen {
			continue
		}
		if !fresh {
			if observed.Valid {
				if at, parseErr := time.Parse(time.RFC3339Nano, observed.String); parseErr == nil {
					age := max(m.stamp.Sub(at), time.Second)
					if prev, ok := m.stale[key]; !ok || age < prev {
						if m.stale == nil {
							m.stale = map[capKey]time.Duration{}
						}
						m.stale[key] = age
					}
				}
			}
			continue
		}
		delete(m.stale, key)
		row := planCapacity{resourceID: resourceID, total: total, free: free, growth: growths[resourceID]}
		if evidence.Valid {
			var e struct {
				FloorBytes int64  `json:"floor_bytes"`
				ThinPool   string `json:"thin_pool"`
			}
			if json.Unmarshal([]byte(evidence.String), &e) == nil {
				if kind == "ram" && e.FloorBytes > 0 {
					row.floor = e.FloorBytes
				}
				if kind == "disk" {
					row.thinPool = e.ThinPool
				}
			}
		}
		if kind == "disk" && strings.HasPrefix(filesystem, thinPoolPrefix) {
			row.thinPool = strings.TrimPrefix(filesystem, thinPoolPrefix)
		}
		m.capacity[key] = row
	}
	if err = rows.Err(); err != nil {
		return err
	}
	claims, err := tx.QueryContext(ctx, `SELECT ri.stable_identity,ri.kind,ri.node_id,c.claim_kind,c.evidence_json FROM external_claims c JOIN resource_instances ri ON ri.id=c.resource_id
		WHERE c.cleared_at IS NULL AND (ri.kind='gpu' OR c.claim_kind=$1) ORDER BY c.first_observed_at`, ClaimOwnerUse)
	if err != nil {
		return err
	}
	defer claims.Close()
	for claims.Next() {
		var identity, kind, node, claimKind, evidence string
		if err = claims.Scan(&identity, &kind, &node, &claimKind, &evidence); err != nil {
			return err
		}
		if kind != "gpu" {
			if m.owners == nil {
				m.owners = map[string][]string{}
			}
			if !slices.Contains(m.owners[node], kind) {
				m.owners[node] = append(m.owners[node], kind)
			}
			continue
		}
		device := m.devices[identity]
		if device == nil {
			continue
		}
		if claimKind == ClaimOwnerUse {
			device.owner = true
			continue
		}
		if claimKind == "external_process" {
			if !device.external {
				var e map[string]string
				_ = json.Unmarshal([]byte(evidence), &e)
				device.evidence = strings.TrimSpace(fmt.Sprintf("pid %s %s", e["pid"], e["process_name"]))
			}
			device.external = true
		} else {
			device.unattributed = true
		}
	}
	return claims.Err()
}

func (m *planModel) loadLeases(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `SELECT l.id,l.execution_id,COALESCE(l.attempt_id,''),l.executor_id,x.node_id,x.enabled,l.state,l.coordination_epoch,COALESCE(a.state,''),
		e.persistent,e.persistent_strong,e.checkpointable,e.preemptible,e.state,e.project_scope_id,COALESCE(e.task_scope_id,e.queue_scope_id,e.project_scope_id),COALESCE(e.started_at,''),
		EXISTS(SELECT 1 FROM gang_members gm WHERE gm.execution_id=e.id),
		COALESCE((SELECT MIN(CASE WHEN COALESCE(rr.policy_json::jsonb->>'on_unattributed_activity','wait')='allow' THEN 1 ELSE 0 END)
			FROM resource_requests rr WHERE rr.execution_id=e.id AND rr.request_type='exclusive' AND rr.kind='gpu'),0),
		COALESCE(u.ram_held_bytes,u.ram_bytes),COALESCE(u.ram_held_peak_bytes,u.ram_peak_bytes),u.observed_at,l.ram_unknown,
		e.queue_scope_id,e.task_scope_id,e.argv_json,COALESCE(a.started_at,''),a.exited_at IS NOT NULL,e.ports_json,COALESCE(l.store_id,'')
		FROM leases l JOIN executors x ON x.id=l.executor_id JOIN execution_requests e ON e.id=l.execution_id
		LEFT JOIN attempts a ON a.id=l.attempt_id LEFT JOIN attempt_usage u ON u.attempt_id=l.attempt_id
		WHERE l.state IN `+liveLeaseStates+` ORDER BY l.id`)
	if err != nil {
		return err
	}
	type usage struct {
		ram, peak sql.NullInt64
		at        sql.NullString
	}
	usages := map[string]usage{}
	running := map[string]bool{}
	for rows.Next() {
		l := &planLease{capacity: map[capKey]int64{}, used: map[capKey]int64{}}
		var executorEnabled, checkpointable, preemptible bool
		var leaseState, attemptState, executionState, started string
		var u usage
		var portsRaw sql.NullString
		if err = rows.Scan(&l.id, &l.executionID, &l.attemptID, &l.executorID, &l.nodeID, &executorEnabled, &leaseState, &l.epoch, &attemptState,
			&l.persistent, &l.persistentStrong, &checkpointable, &preemptible, &executionState, &l.projectID, &l.label, &started, &l.gang, &l.allowsUnattributed,
			&u.ram, &u.peak, &u.at, &l.ramUnknown, &l.queueID, &l.taskID, &l.argvJSON, &l.attemptStarted, &l.attemptExited, &portsRaw, &l.storeID); err != nil {
			rows.Close()
			return err
		}
		if ports, err := decodePorts(portsRaw); err == nil {
			for _, p := range ports {
				m.portHolders[portKey(l.nodeID, p.Host)] = l.id
			}
		}
		l.startedAt, _ = time.Parse(time.RFC3339Nano, started)
		l.bench = m.benchQueue != "" && l.queueID != nil && *l.queueID == m.benchQueue
		live := l.attemptID != "" && leaseState == "active" && attemptState == "running" && executionState == "started" && executorEnabled
		l.victim = live && (l.weakPersistent() || l.bench && checkpointable && preemptible)
		running[l.id] = attemptState == "running" || attemptState == "quiescing"
		usages[l.id] = u
		m.leases[l.id] = l
		m.leaseIDs = append(m.leaseIDs, l.id)
	}
	if err = rows.Close(); err != nil {
		return err
	}
	items, err := tx.QueryContext(ctx, `SELECT li.lease_id,li.kind,li.quantity,li.filesystem,COALESCE(ri.stable_identity,''),COALESCE(ri.node_id,''),COALESCE(ri.admin_state,'')
		FROM lease_items li JOIN leases l ON l.id=li.lease_id LEFT JOIN resource_instances ri ON ri.id=li.resource_id
		WHERE l.state IN `+liveLeaseStates+` ORDER BY li.lease_id,li.kind,li.filesystem`)
	if err != nil {
		return err
	}
	defer items.Close()
	for items.Next() {
		var leaseID, kind, filesystem, identity, resourceNode, adminState string
		var quantity int64
		if err = items.Scan(&leaseID, &kind, &quantity, &filesystem, &identity, &resourceNode, &adminState); err != nil {
			return err
		}
		l := m.leases[leaseID]
		if l == nil || kind == "cpu" || kind == "ram" {
			continue
		}
		if kind == "gpu" {
			l.devices = append(l.devices, identity)
			if device := m.devices[identity]; device != nil {
				device.lease = leaseID
			}
			continue
		}
		l.capacity[capKey{l.nodeID, kind, filesystem}] += quantity
		_ = resourceNode
		_ = adminState
	}
	if err = items.Err(); err != nil {
		return err
	}
	for _, l := range m.leases {
		for _, identity := range l.devices {
			device := m.devices[identity]
			if device == nil || device.external || device.unattributed && !l.allowsUnattributed || !m.deviceObserved(identity, l.nodeID) {
				l.victim = false
			}
		}
		u := usages[l.id]
		if !running[l.id] {
			continue
		}
		l.ramPeak = u.peak.Int64
		at, parseErr := time.Parse(time.RFC3339Nano, u.at.String)
		if !u.at.Valid || parseErr != nil || m.stamp.Sub(at) > usageFreshness || !u.ram.Valid {
			continue
		}
		l.ramUsed, l.ramMeasured = u.ram.Int64, true
	}
	commands, err := tx.QueryContext(ctx, `SELECT c.attempt_id,c.origin,c.id,c.state FROM commands c JOIN leases l ON l.attempt_id=c.attempt_id
		WHERE c.kind='suspend' AND l.state IN `+liveLeaseStates+` ORDER BY c.created_at`)
	if err != nil {
		return err
	}
	defer commands.Close()
	byAttempt := map[string]*planLease{}
	for _, l := range m.leases {
		if l.attemptID != "" {
			byAttempt[l.attemptID] = l
		}
	}
	refused := map[*planLease]bool{}
	for commands.Next() {
		var attemptID, origin, commandID, state string
		if err = commands.Scan(&attemptID, &origin, &commandID, &state); err != nil {
			return err
		}
		l := byAttempt[attemptID]
		if l == nil {
			continue
		}
		if state == "rejected" {
			refused[l] = true
			continue
		}
		if !l.suspending {
			l.suspending = true
			if origin == "yield" {
				l.preemptionCommand = commandID
			}
		}
	}
	if err = commands.Err(); err != nil {
		return err
	}
	terminating, err := tx.QueryContext(ctx, `SELECT attempt_id FROM yield_terminations WHERE state='pending'`)
	if err != nil {
		return err
	}
	defer terminating.Close()
	for terminating.Next() {
		var attemptID string
		if err = terminating.Scan(&attemptID); err != nil {
			return err
		}
		if l := byAttempt[attemptID]; l != nil {
			l.terminating = true
		}
	}
	if err = terminating.Err(); err != nil {
		return err
	}
	made, err := tx.QueryContext(ctx, `SELECT y.node_id,MAX(LEAST(GREATEST(y.requested_at::timestamptz,COALESCE(a.quiesced_at::timestamptz,'infinity'::timestamptz))+make_interval(secs=>$3),
		y.requested_at::timestamptz+make_interval(secs=>$4))),BOOL_AND(e.persistent_strong) FROM yield_terminations y
		JOIN execution_requests e ON e.id=substring(y.reason FROM '^`+roomFor+`(\S+)') AND e.state='waiting'
		JOIN attempts a ON a.id=y.attempt_id LEFT JOIN admission_waits w ON w.execution_id=e.id
		WHERE y.requested_at::timestamptz>$2::timestamptz AND (y.requested_at::timestamptz>$1::timestamptz
			OR COALESCE(w.node_id,'') IN('',y.node_id) AND (a.quiesced_at IS NULL OR a.quiesced_at::timestamptz>$1::timestamptz))
		GROUP BY y.node_id`, m.stamp.Add(-roomGrace).Format(time.RFC3339Nano), m.stamp.Add(-roomMadeMax).Format(time.RFC3339Nano), roomGrace.Seconds(), roomMadeMax.Seconds())
	if err != nil {
		return err
	}
	defer made.Close()
	m.roomMade = map[string]roomMade{}
	for made.Next() {
		var node string
		var until time.Time
		var strong bool
		if err = made.Scan(&node, &until, &strong); err != nil {
			return err
		}
		m.roomMade[node] = roomMade{until: until, strong: strong}
	}
	if err = made.Err(); err != nil {
		return err
	}
	m.roomFor = map[[2]string]roomHeld{}
	err = eachRow(ctx, tx, `SELECT e.id,y.node_id,MAX(y.requested_at::timestamptz)+make_interval(secs=>$2),
		COALESCE(string_agg(DISTINCT r.stable_identity,',' ORDER BY r.stable_identity),'') FROM yield_terminations y
		JOIN execution_requests e ON e.id=substring(y.reason FROM '^`+roomFor+`(\S+)') AND e.state='waiting'
		LEFT JOIN admission_waits w ON w.execution_id=e.id
		LEFT JOIN leases vl ON vl.attempt_id=y.attempt_id LEFT JOIN lease_items vi ON vi.lease_id=vl.id AND vi.kind='gpu'
		LEFT JOIN resource_instances r ON r.id=vi.resource_id
		WHERE y.requested_at::timestamptz>$1::timestamptz AND COALESCE(w.node_id,'') IN('',y.node_id)
		AND NOT `+roomTakenSQL+` GROUP BY 1,2`,
		[]any{m.stamp.Add(-roomMadeMax).Format(time.RFC3339Nano), roomMadeMax.Seconds()}, func(rows *sql.Rows) error {
			var waiter, node, devices string
			var held roomHeld
			if err := rows.Scan(&waiter, &node, &held.until, &devices); err != nil {
				return err
			}
			if devices != "" {
				held.devices = strings.Split(devices, ",")
			}
			m.roomFor[[2]string{waiter, node}] = held
			return nil
		})
	if err != nil {
		return err
	}
	m.roomKills = map[[2]string]roomKills{}
	err = eachRow(ctx, tx, `SELECT substring(y.reason FROM '^`+roomFor+`(\S+)'),y.node_id,COUNT(DISTINCT date_trunc('minute',y.requested_at::timestamptz)),MAX(y.requested_at::timestamptz)
		FROM yield_terminations y WHERE y.reason LIKE '`+roomFor+`%' AND y.requested_at::timestamptz>$1::timestamptz AND NOT `+roomTakenSQL+` GROUP BY 1,2`,
		[]any{m.stamp.Add(-roomKillsWindow).Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
			var waiter, node string
			var k roomKills
			if err := rows.Scan(&waiter, &node, &k.times, &k.last); err != nil {
				return err
			}
			m.roomKills[[2]string{waiter, node}] = k
			return nil
		})
	if err != nil {
		return err
	}
	for l := range refused {
		if !l.suspending {
			l.victim = false
		}
	}
	return nil
}

func (m *planModel) executor(executorID string) (planExecutor, bool) {
	for _, e := range m.executors {
		if e.id == executorID {
			return e, true
		}
	}
	return planExecutor{}, false
}

func (m *planModel) onNode(slot planSlot, caller planExecutor, selector string) planExecutor {
	if caller.id != "" && caller.nodeID == slot.executor.nodeID && selectors.Matches(selector, caller.nodeID, caller.attributes) && (m.engineFailing[caller.id] == "" || m.engineFailing[slot.executor.id] != "") {
		return caller
	}
	return slot.executor
}

func (m *planModel) deviceObserved(identity, node string) bool {
	for _, g := range m.gpus[node] {
		if g.device == identity {
			return g.fresh
		}
	}
	return false
}

func sortedCapKeys(capacity map[capKey]int64) []capKey {
	keys := make([]capKey, 0, len(capacity))
	for k := range capacity {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].kind != keys[j].kind {
			return keys[i].kind < keys[j].kind
		}
		return keys[i].filesystem < keys[j].filesystem
	})
	return keys
}

const growthSettles = time.Hour

func (m *planModel) growthOf(c planCapacity) int64 {
	if m.growthGone {
		return 0
	}
	return c.growth
}

func (m *planModel) watermark(c planCapacity) int64 {
	if m.policy.DiskMinFreeBytes <= 0 || !c.total.Valid || c.thinPool != "" {
		return 0
	}
	return min(m.policy.DiskMinFreeBytes, c.total.Int64/20)
}

func (m *planModel) findLowDisk() {
	for _, key := range sortedPlanKeys(m.capacity) {
		c := m.capacity[key]
		if key.kind != "disk" || !c.free.Valid {
			continue
		}
		if mark := m.watermark(c); c.free.Int64 < mark {
			m.lowDisk[key.node] = append(m.lowDisk[key.node], fmt.Sprintf("%s has %s free, under the %s watermark", key.filesystem, formatBytes(c.free.Int64), formatBytes(mark)))
		}
	}
}

func (m *planModel) countStored() {
	for _, id := range m.leaseIDs {
		l := m.leases[id]
		if !l.stored.Valid || l.storeID == "" {
			continue
		}
		var key capKey
		for _, s := range m.workStores[l.nodeID] {
			if s.id != l.storeID {
				continue
			}
			key = capKey{l.nodeID, "disk", s.filesystem}
			if _, held := l.capacity[key]; !held {
				if poolKey, _, pooled := m.thinPoolOf(key, m.capacity[key]); pooled {
					key = poolKey
				}
			}
		}
		quantity, held := l.capacity[key]
		if !held || quantity <= 0 {
			continue
		}
		l.used[key] = min(max(l.stored.Int64, 0), quantity)
	}
}

func (m *planModel) nodeWideLow(node string, demand planDemand) []string {
	var low []string
	for _, message := range m.lowDisk[node] {
		filesystem, _, _ := strings.Cut(message, " has ")
		volatile := slices.ContainsFunc(m.workStores[node], func(s planStore) bool { return s.filesystem == filesystem })
		switch {
		case m.rootPools[node].filesystem == filesystem:
		case volatile && demand.chooseStore:
		case !volatile && m.storeFilesystems[[2]string{node, filesystem}]:
		default:
			low = append(low, message)
		}
	}
	return low
}

func sortedPlanKeys(capacity map[capKey]planCapacity) []capKey {
	keys := make([]capKey, 0, len(capacity))
	for k := range capacity {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.node != b.node {
			return a.node < b.node
		}
		if a.kind != b.kind {
			return a.kind < b.kind
		}
		return a.filesystem < b.filesystem
	})
	return keys
}

func (m *planModel) countRAM() {
	m.speculating = map[string][]string{}
	for _, id := range m.leaseIDs {
		l := m.leases[id]
		if l.attemptExited {
			continue
		}
		key := capKey{l.nodeID, "ram", ""}
		l.capacity[key] = max(l.ramUsed, l.ramPeak, l.ramHistory)
		if l.ramMeasured {
			l.used[key] = l.ramUsed
		}
		if l.ramUnknown && m.policy.RAMSettle > 0 && !m.ramSettled(l) {
			m.speculating[l.nodeID] = append(m.speculating[l.nodeID], id)
		}
	}
}

func (m *planModel) ramSettled(l *planLease) bool {
	started, err := time.Parse(time.RFC3339Nano, l.attemptStarted)
	return err == nil && l.ramMeasured && m.stamp.Sub(started) >= m.policy.RAMSettle
}

func (m *planModel) ramSettlesAt(id string) (time.Time, bool) {
	l := m.leases[id]
	if l == nil {
		return time.Time{}, false
	}
	started, err := time.Parse(time.RFC3339Nano, l.attemptStarted)
	if err != nil {
		return time.Time{}, false
	}
	at := started.Add(m.policy.RAMSettle)
	return at, at.After(m.stamp)
}

func (m *planModel) settledBy(id string) bool {
	if m.ramSettledBy.IsZero() {
		return false
	}
	at, ok := m.ramSettlesAt(id)
	return ok && !m.ramSettledBy.Before(at)
}

func (m *planModel) available(key capKey, c planCapacity, freed func(string) bool) (int64, bool) {
	var reserved, outstanding, reclaimed int64
	for _, leaseID := range m.leaseIDs {
		l := m.leases[leaseID]
		quantity, ok := l.capacity[key]
		if !ok {
			continue
		}
		used, measured := l.used[key]
		if freed(leaseID) {
			if key.kind == "ram" && measured {
				reclaimed += used
			}
			continue
		}
		reserved += quantity
		outstanding += quantity - used
	}
	switch key.kind {
	case "cpu":
		return c.total.Int64 - reserved, c.total.Valid
	case "ram":
		if !c.total.Valid || !c.free.Valid {
			return 0, false
		}
		return min(c.total.Int64-reserved, min(c.total.Int64, c.free.Int64+reclaimed)-outstanding-c.floor), true
	default:
		return c.free.Int64 - outstanding, c.free.Valid
	}
}

func (m *planModel) keptCapacity(key capKey, kept func(string) bool) int64 {
	var total int64
	for _, id := range m.leaseIDs {
		if kept(id) {
			total += m.leases[id].capacity[key]
		}
	}
	return total
}

func (m *planModel) keptOn(leaseID string) bool { return !m.transientlyFreed(leaseID) }

func noneFreed(string) bool { return false }
func allFreed(string) bool  { return true }

func (m *planModel) transientlyFreed(leaseID string) bool {
	l := m.leases[leaseID]
	return l == nil || !l.persistentStrong || l.terminating || l.suspending
}

func (m *planModel) fit(node string, demand planDemand, ov planOverlay, freed func(string) bool) planFit {
	f := planFit{ok: true, node: node}
	if low := m.nodeWideLow(node, demand); len(low) != 0 {
		f.fail("disk_low_watermark", node+": "+strings.Join(low, "; "), false)
		return f
	}
	if moving := m.storeMoving[node]; moving != "" {
		f.fail("store_moving", moving, false)
		return f
	}
	if problem := m.nodeEngineFailing[node]; problem != "" {
		f.fail("container_engine_failing", node+": its container engine fails: "+problem, false)
		return f
	}
	for _, host := range demand.ports {
		key := portKey(node, host)
		if id := m.portHolders[key]; id != "" && !freed(id) {
			by := id
			if l := m.leases[id]; l != nil && l.label != "" {
				by = l.label
			}
			f.fail("port_in_use", fmt.Sprintf("%s: host port %d is published by %s", node, host, by), false)
			return f
		}
		if ov.ports[key] != "" {
			f.fail("port_in_use", fmt.Sprintf("%s: host port %d is published by another execution placed now", node, host), false)
			return f
		}
		f.ports = append(f.ports, key)
	}
	if kinds := m.owners[node]; len(kinds) != 0 {
		f.fail("owner_use", node+": its owner is using its "+strings.Join(kinds, " and "), false)
		return f
	}
	for _, id := range m.speculating[node] {
		if !freed(id) && !m.unspeculated[id] && !m.settledBy(id) {
			f.fail("ram_unknown", fmt.Sprintf("%s: how much RAM %s uses is not known yet, so nothing else is placed there until it has run %s", node, m.leaseLabel(id), formatAbout(m.policy.RAMSettle)), false)
			return f
		}
	}
	if by := ov.speculating[node]; by != "" && m.policy.RAMSettle > 0 {
		f.fail("ram_unknown", fmt.Sprintf("%s: how much RAM %s, placed there first, uses is not known yet, so nothing else is placed there until it has run %s", node, m.waiterLabel(by), formatAbout(m.policy.RAMSettle)), false)
		return f
	}
	taken := map[string]bool{}
	for _, d := range demand.gpus {
		var chosen int64
		var external, unattributed, stale, leased, held, lowMemory, owned, oldGPU bool
		var holders, evidence, heldFor []string
		for _, g := range m.gpus[node] {
			if chosen == d.count {
				break
			}
			if taken[g.device] || d.constraints.Device != "" && g.device != d.constraints.Device {
				continue
			}
			device := m.devices[g.device]
			if by := ov.devices[g.device]; by != "" {
				held = true
				heldFor = append(heldFor, m.waiterLabel(by))
				continue
			}
			released := false
			if device.lease != "" {
				if !freed(device.lease) {
					leased = true
					holders = append(holders, m.leaseLabel(device.lease))
					continue
				}
				released = true
			}
			if device.owner {
				owned = true
				continue
			}
			if device.external {
				external = true
				evidence = append(evidence, g.device+" ("+device.evidence+")")
				continue
			}
			if device.unattributed && d.policy.Unattributed != "allow" && !(released && m.leases[device.lease].allowsUnattributed) {
				unattributed = true
				continue
			}
			if !g.fresh {
				stale = true
				continue
			}
			if !g.total.Valid || g.total.Int64 < d.constraints.MinTotal {
				continue
			}
			if m.policy.gpuTooOld(g.cc, d.constraints.MinCC) {
				oldGPU = true
				continue
			}
			if !released && (!g.free.Valid || g.free.Int64 < d.constraints.MinFree) || released && g.total.Int64 < d.constraints.MinFree {
				lowMemory = true
				continue
			}
			taken[g.device] = true
			f.gpus = append(f.gpus, g.id)
			f.devices = append(f.devices, g.device)
			chosen++
		}
		if chosen == d.count {
			continue
		}
		need := fmt.Sprintf("%s: %d GPU(s) needed, %d usable", node, d.count, chosen)
		if d.constraints.MinTotal > 0 {
			need = fmt.Sprintf("%s: %d GPU(s) of >= %s needed, %d usable", node, d.count, formatBytes(d.constraints.MinTotal), chosen)
		}
		if d.constraints.Device != "" {
			need = fmt.Sprintf("%s: GPU %s needed, not usable", node, d.constraints.Device)
		}
		if oldGPU && d.constraints.MinCC != "" {
			need += fmt.Sprintf("; compute capability %s or newer needed", d.constraints.MinCC)
		} else if oldGPU {
			need += fmt.Sprintf("; compute capability %s or newer needed (the daemon's scheduler.gpu_min_compute_capability for a task that names none; a task that runs on older GPUs says min_compute_capability)", m.policy.GPUMinComputeCapability)
		}
		switch {
		case owned:
			f.fail("owner_use", need+"; its owner is using it", false)
		case external:
			f.fail("external_claim", need+"; used by a process Kairo did not start: "+strings.Join(evidence, ", "), d.policy.External == "fail")
		case unattributed:
			f.fail("unattributed_activity", need+"; memory in use by no process Kairo can see", d.policy.Unattributed == "fail")
		case stale:
			f.fail("stale_observation", need+"; the GPU observation is out of date", d.policy.Stale == "fail")
		case held:
			message := need + "; held for " + strings.Join(unique(heldFor), ", ") + ", ahead of this one"
			if leased {
				message += ", the rest leased by " + strings.Join(unique(holders), ", ")
			}
			f.fail("held_for_earlier", message, false)
		case leased:
			f.fail("gpu_leased", need+"; leased by "+strings.Join(unique(holders), ", "), false)
		case lowMemory:
			f.fail("gpu_memory_low", need+fmt.Sprintf("; less than %s of GPU memory free", formatBytes(d.constraints.MinFree)), false)
		default:
			f.fail("insufficient_gpu", need, false)
		}
	}
	for _, c := range m.capacityDemands(node, demand) {
		if c.kind == "disk" && c.filesystem == "" {
			continue
		}
		key := capKey{node, c.kind, c.filesystem}
		row, registered := m.capacity[key]
		name := c.kind
		if c.kind == "disk" {
			name = "disk " + c.filesystem
		}
		if !registered {
			if secs, stale := m.staleSeconds(key); stale {
				f.fail("stale_observation", fmt.Sprintf("%s: %s observation %d s old", node, name, secs), false)
				continue
			}
			f.fail("insufficient_"+c.kind, fmt.Sprintf("%s: no observed %s", node, name), false)
			continue
		}
		available, known := m.available(key, row, freed)
		if !known {
			f.fail("insufficient_"+c.kind, fmt.Sprintf("%s: %s is not observed", node, name), false)
			continue
		}
		available -= ov.capacity[key] + f.chosen(key)
		heldNote := m.heldNote(key, ov)
		floor := int64(0)
		if c.kind == "disk" {
			floor = max(c.minFreeAfter, m.watermark(row)) + m.growthOf(row)
		}
		if available-c.quantity >= floor {
			f.capacity = append(f.capacity, planCapacityChoice{resourceID: row.resourceID, key: key, quantity: c.quantity})
			continue
		}
		if part := min(c.quantity, available-floor); part > 0 {
			f.capacity = append(f.capacity, planCapacityChoice{resourceID: row.resourceID, key: key, quantity: part})
		}
		have := max(0, available-floor)
		if c.kind == "disk" && row.growth > 0 {
			f.fail("insufficient_disk", fmt.Sprintf("%s: %s %s needed, %s free (%s kept free for what runs there: its writes in the last hour)%s", node, formatBytes(c.quantity), name, formatBytes(have), formatBytes(row.growth), heldNote), false)
		} else {
			f.fail("insufficient_"+c.kind, fmt.Sprintf("%s: %s %s needed, %s free%s", node, formatBytes(c.quantity), name, formatBytes(have), heldNote), false)
		}
	}
	if demand.ramNeed > 0 {
		m.fitRAM(&f, node, demand, ov, freed)
	}
	if demand.chooseStore {
		m.chooseStore(&f, node, demand, ov, freed)
	}
	return f
}

func (m *planModel) heldNote(key capKey, ov planOverlay) string {
	held := ov.capacity[key]
	if held <= 0 {
		return ""
	}
	var by []string
	for _, id := range ov.takers[key] {
		by = append(by, m.waiterLabel(id))
	}
	return " (" + formatBytes(held) + " held for " + strings.Join(unique(by), ", ") + ")"
}

func (m *planModel) fitRAM(f *planFit, node string, demand planDemand, ov planOverlay, freed func(string) bool) {
	key := capKey{node, "ram", ""}
	row, registered := m.capacity[key]
	if !registered && !m.ramTracked[node] {
		return
	}
	if !registered {
		if secs, stale := m.staleSeconds(key); stale {
			f.fail("stale_observation", fmt.Sprintf("%s: ram observation %d s old", node, secs), false)
			return
		}
		f.fail("insufficient_ram", node+": its ram is not observed now", false)
		return
	}
	available, known := m.available(key, row, freed)
	if !known {
		f.fail("insufficient_ram", node+": ram is not observed", false)
		return
	}
	available -= ov.capacity[key] + f.chosen(key)
	if available >= demand.ramNeed {
		take := demand.ramNeed
		if demand.ramUnknown && m.policy.RAMSettle > 0 {
			take = available
		}
		f.capacity = append(f.capacity, planCapacityChoice{resourceID: row.resourceID, key: key, quantity: take})
		f.ramUnknown = demand.ramUnknown
		return
	}
	if part := min(demand.ramNeed, available); part > 0 {
		f.capacity = append(f.capacity, planCapacityChoice{resourceID: row.resourceID, key: key, quantity: part})
	}
	why := "the most runs like it used, and a margin"
	switch {
	case demand.ramOOM > 0:
		why = "it ran out of memory at " + formatBytes(demand.ramOOM) + ", and a margin"
	case demand.ramUnknown:
		why = "the least a run is tried with: no run like it has ended yet"
	}
	var notes []string
	if row.floor > 0 {
		notes = append(notes, formatBytes(row.floor)+" kept free on the node")
	}
	notes = append(notes, m.growthHeld(key, freed)...)
	kept := ""
	if len(notes) != 0 {
		kept = " (" + strings.Join(notes, "; ") + ")"
	}
	f.fail("insufficient_ram", fmt.Sprintf("%s: %s ram needed (%s), %s free%s%s", node, formatBytes(demand.ramNeed), why, formatBytes(max(0, available)), kept, m.heldNote(key, ov)), false)
}

const growthNoted = 1 << 30

func (m *planModel) growthHeld(key capKey, freed func(string) bool) []string {
	type growth struct {
		id                       string
		by, capacity, used, peak int64
	}
	var grown []growth
	for _, id := range m.leaseIDs {
		l := m.leases[id]
		if l.nodeID != key.node || freed(id) || l.ramHistory <= max(l.ramUsed, l.ramPeak) {
			continue
		}
		used, measured := l.used[key]
		if by := l.capacity[key] - used; measured && by >= growthNoted {
			grown = append(grown, growth{id: id, by: by, capacity: l.capacity[key], used: used, peak: max(used, l.ramPeak)})
		}
	}
	sort.Slice(grown, func(i, j int) bool {
		return grown[i].by > grown[j].by || grown[i].by == grown[j].by && grown[i].id < grown[j].id
	})
	var notes []string
	for i, g := range grown {
		if i == 2 {
			break
		}
		own := formatBytes(g.used) + " used now"
		if g.peak-g.used >= growthNoted/4 {
			own = fmt.Sprintf("its own peak %s, %s used now", formatBytes(g.peak), formatBytes(g.used))
		}
		notes = append(notes, fmt.Sprintf("%s held for %s to grow to %s, the most runs like it used (%s)", formatBytes(g.by), m.leaseLabel(g.id), formatBytes(g.capacity), own))
	}
	return notes
}

func (m *planModel) capacityDemands(node string, demand planDemand) []capDemand {
	if p, ok := m.rootPools[node]; ok && demand.container {
		return append(append([]capDemand(nil), demand.capacity...), capDemand{kind: "disk", filesystem: p.filesystem, quantity: p.reserve})
	}
	return demand.capacity
}

func (m *planModel) waiterLabel(executionID string) string {
	if label := m.waiters[executionID]; label != "" {
		return label
	}
	return executionID
}

func (m *planModel) leaseLabel(leaseID string) string {
	l := m.leases[leaseID]
	label := m.labels[l.projectID] + "/" + l.label
	switch {
	case l.persistentStrong:
		label += " (strong persistent)"
	case l.persistent:
		label += " (persistent)"
	case l.bench:
		label += " (hardware bench)"
	}
	switch {
	case l.suspending:
		label += " (suspending)"
	case l.terminating:
		label += " (being killed)"
	}
	return label
}

func (m *planModel) freeGPUs(node string, ov planOverlay, taken []string) int {
	n := 0
	for _, g := range m.gpus[node] {
		device := m.devices[g.device]
		if device.lease == "" && ov.devices[g.device] == "" && !device.external && g.fresh && !slices.Contains(taken, g.device) {
			n++
		}
	}
	return n
}

func (m *planModel) better(a, b planFit, ov planOverlay) bool {
	if fa, fb := m.freeGPUs(a.node, ov, a.devices), m.freeGPUs(b.node, ov, b.devices); fa != fb {
		return fa < fb
	}
	if ra, rb := m.ramRoom(a.node, ov), m.ramRoom(b.node, ov); ra != rb {
		return ra > rb
	}
	return a.node < b.node
}

func (m *planModel) ramRoom(node string, ov planOverlay) int64 {
	key := capKey{node, "ram", ""}
	row, ok := m.capacity[key]
	if !ok {
		return 0
	}
	available, _ := m.available(key, row, noneFreed)
	return available - ov.capacity[key]
}

func (m *planModel) staleSeconds(key capKey) (int64, bool) {
	age, ok := m.stale[key]
	if !ok {
		return 0, false
	}
	return max(int64(age/time.Second), 1), true
}

func (m *planModel) neverHolds(node string, demand planDemand, kept func(string) bool) string {
	if problem := m.nodeEngineFailing[node]; problem != "" {
		return node + ": its container engine fails: " + problem
	}
	for _, host := range demand.ports {
		if id := m.portHolders[portKey(node, host)]; id != "" && kept(id) {
			return fmt.Sprintf("%s: host port %d is published by %s", node, host, m.leaseLabel(id))
		}
	}
	taken := map[string]bool{}
	for _, d := range demand.gpus {
		var usable int64
		for _, g := range m.gpus[node] {
			if usable == d.count {
				break
			}
			if taken[g.device] || d.constraints.Device != "" && g.device != d.constraints.Device || g.total.Valid && (g.total.Int64 < d.constraints.MinTotal || g.total.Int64 < d.constraints.MinFree) || m.policy.gpuTooOld(g.cc, d.constraints.MinCC) {
				continue
			}
			if device := m.devices[g.device]; device != nil && device.lease != "" && kept(device.lease) {
				continue
			}
			taken[g.device] = true
			usable++
		}
		if usable < d.count {
			return fmt.Sprintf("%s: %d GPUs it can use, %d needed", node, usable, d.count)
		}
	}
	if demand.ramNeed > 0 && m.ramTracked[node] {
		key := capKey{node, "ram", ""}
		row, registered := m.capacity[key]
		if !registered {
			if _, stale := m.staleSeconds(key); !stale {
				return node + ": its ram is not observed now"
			}
		} else if have := row.total.Int64 - row.floor - m.keptCapacity(key, kept); row.total.Valid && demand.ramNeed > have {
			return fmt.Sprintf("%s: %s ram needed, %s in all", node, formatBytes(demand.ramNeed), formatBytes(have))
		}
	}
	if m.lacksWorkStore(node, demand) {
		return node + ": no usable volatile store to hold its scratch and output"
	}
	return ""
}
