package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"kairo/internal/instant"
	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

const notBeforeHold = 2 * time.Hour

type SchedulingPolicy struct {
	DiskMinFreeBytes  int64
	GangSegmentPrefix string
}

const DefaultDiskMinFreeBytes = 5 << 30

func (s *Store) SetSchedulingPolicy(p SchedulingPolicy) { s.policy = p }

func (s *Store) SchedulingPolicy() SchedulingPolicy { return s.policy }

const (
	executorLiveWindow = time.Minute
	usageFreshness     = 2 * time.Minute
)

const liveLeaseStates = dbtx.LiveLeaseStates

type planExecutor struct {
	id, nodeID, attributes, nodeAttributes string
}

type planGPU struct {
	id, nodeID, device string
	fresh              bool
	total, free        sql.NullInt64
}

type planDevice struct {
	lease                  string
	external, unattributed bool
	owner                  bool
	evidence               string
}

type capKey struct{ node, kind, filesystem string }

type planCapacity struct {
	resourceID  string
	total, free sql.NullInt64
	floor       int64
	growth      int64
	thinPool    string
}

const thinPoolPrefix = "lvm-thin:"

type planLease struct {
	id, executionID, attemptID, executorID, nodeID, projectID, label string
	epoch                                                            int64
	gang                                                             bool
	startedAt                                                        time.Time
	persistent, bench                                                bool
	victim, suspending, terminating, allowsUnattributed              bool
	preemptionCommand                                                string
	devices                                                          []string
	capacity                                                         map[capKey]int64
	used                                                             map[capKey]int64
	cpuMin                                                           int64
	ramExpected                                                      int64
	cpuExpected                                                      int64
	queueID, taskID                                                  *string
	argvJSON                                                         string
	attemptStarted                                                   string
	attemptExited                                                    bool
	storeID                                                          string
	stored                                                           sql.NullInt64
}

type gpuDemand struct {
	count       int64
	constraints gpuConstraints
	policy      conflictPolicy
}

type capDemand struct {
	kind, filesystem string
	quantity         int64
	minFreeAfter     int64
}

type planDemand struct {
	persistent          bool
	gpus                []gpuDemand
	capacity            []capDemand
	ports               []int
	chooseStore         bool
	project             string
	homeNode, homeStore string
	container           bool
}

type planRank struct {
	rank      int
	candidate executionCandidate
	demand    planDemand
}

type planCandidate struct {
	executionCandidate
	bench      bool
	label      string
	demand     planDemand
	gangID     string
	ranks      []planRank
	links      *gangLinks
	submitted  time.Time
	inputsWait string
	storeWait  string
	endsIn     time.Duration
	output     *candidateOutput

	nodeFromInputs bool
	inputCosts     []data.InputCost
	inputRooms     map[string]data.StoreRoom
	inputRefusals  map[string]map[string]string
	replannedAt    time.Time

	pending      bool
	pendingOn    []string
	pendingNodes []string
	pendingAfter string
}

type planModel struct {
	stamp       time.Time
	policy      SchedulingPolicy
	executors   []planExecutor
	gpus        map[string][]planGPU
	devices     map[string]*planDevice
	capacity    map[capKey]planCapacity
	leases      map[string]*planLease
	leaseIDs    []string
	lowDisk     map[string][]string
	storeMoving map[string]string
	workStores  map[string][]planStore
	caches      map[string]map[string]int64
	portHolders map[string]string
	labels      map[string]string
	benchQueue  string
	leaseEnds   map[string]time.Time
	perf        *nodePerf
	landable    map[string]bool
	owners      map[string][]string
	routing     map[string]bool
	reach       map[[2]string]bool
	links       map[[2]string]linkEvidence
	metered     map[string]bool

	storeFilesystems map[[2]string]bool
	growthGone       bool

	rootPools     map[string]rootPool
	engineNodes   map[string]int64
	engineFailing map[string]string

	nodeEngineFailing map[string]string

	roomMade  map[string]time.Time
	roomKills map[[2]string]roomKills
	waiters   map[string]string
}

type roomKills struct {
	times int
	last  time.Time
}

func (k roomKills) until() time.Time {
	if k.times == 0 {
		return time.Time{}
	}
	return k.last.Add(min(roomGrace<<min(k.times, 7), roomKillsMaxPause))
}

const (
	roomGrace         = 2 * time.Minute
	roomKillsWindow   = 6 * time.Hour
	roomKillsMaxPause = 2 * time.Hour
	roomPatience      = 10 * time.Minute
	roomWorthShare    = 4
	roomFor           = "room for "
)

type rootPool struct {
	filesystem string
	reserve    int64
}

const (
	rootPoolAttribute    = "root_pool"
	rootReserveAttribute = "root_reserve_bytes"
	runtimeAttribute     = "runtime"
	wslcRuntime          = "wslc"
	incusRuntime         = "incus"
	defaultEngineReserve = 2 << 30
)

type planOverlay struct {
	devices  map[string]string
	capacity map[capKey]int64
	ports    map[string]string
	takers   map[capKey][]string
}

func newOverlay() planOverlay {
	return planOverlay{devices: map[string]string{}, capacity: map[capKey]int64{}, ports: map[string]string{}, takers: map[capKey][]string{}}
}

func (o planOverlay) clone() planOverlay {
	c := newOverlay()
	for k, v := range o.devices {
		c.devices[k] = v
	}
	for k, v := range o.capacity {
		c.capacity[k] = v
	}
	for k, v := range o.ports {
		c.ports[k] = v
	}
	for k, v := range o.takers {
		c.takers[k] = append([]string(nil), v...)
	}
	return c
}

type planCapacityChoice struct {
	resourceID string
	key        capKey
	quantity   int64
}

type planFit struct {
	ok       bool
	node     string
	gpus     []string
	devices  []string
	capacity []planCapacityChoice
	ports    []string
	reason   string
	message  string
	terminal bool
	store    string
	first    string
}

func (f *planFit) fail(reason, message string, terminal bool) {
	f.ok = false
	if f.reason == "" {
		f.reason, f.message, f.terminal, f.first = reason, message, terminal, message
		return
	}
	f.message += "; " + strings.TrimPrefix(message, f.node+": ")
}

func (f *planFit) chosen(key capKey) int64 {
	var total int64
	for _, c := range f.capacity {
		if c.key == key {
			total += c.quantity
		}
	}
	return total
}

func mergedCapacity(choices []planCapacityChoice) []planCapacityChoice {
	type itemKey struct{ resourceID, kind, filesystem string }
	at := map[itemKey]int{}
	var merged []planCapacityChoice
	for _, c := range choices {
		k := itemKey{c.resourceID, c.key.kind, c.key.filesystem}
		if i, ok := at[k]; ok {
			merged[i].quantity += c.quantity
			continue
		}
		at[k] = len(merged)
		merged = append(merged, c)
	}
	return merged
}

const assignedRank = "(another rank of this placement)"

func (o planOverlay) take(f planFit, executionID string) {
	for _, d := range f.devices {
		o.devices[d] = executionID
	}
	for _, k := range f.ports {
		o.ports[k] = executionID
	}
	for _, c := range f.capacity {
		o.capacity[c.key] += c.quantity
		if c.quantity > 0 && !slices.Contains(o.takers[c.key], executionID) {
			o.takers[c.key] = append(o.takers[c.key], executionID)
		}
	}
}

func (o planOverlay) give(f planFit, executionID string) {
	for _, d := range f.devices {
		if o.devices[d] == executionID {
			delete(o.devices, d)
		}
	}
	for _, k := range f.ports {
		if o.ports[k] == executionID {
			delete(o.ports, k)
		}
	}
	for _, c := range f.capacity {
		o.capacity[c.key] -= c.quantity
		o.takers[c.key] = slices.DeleteFunc(o.takers[c.key], func(id string) bool { return id == executionID })
	}
}

func loadPlanModel(ctx context.Context, tx *sql.Tx, policy SchedulingPolicy, callerID string) (*planModel, error) {
	m := &planModel{
		stamp: time.Now().UTC(), policy: policy, gpus: map[string][]planGPU{}, devices: map[string]*planDevice{},
		capacity: map[capKey]planCapacity{}, leases: map[string]*planLease{}, lowDisk: map[string][]string{},
		labels: map[string]string{}, portHolders: map[string]string{},
	}
	if err := m.loadExecutors(ctx, tx, callerID); err != nil {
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
	rows, err := tx.QueryContext(ctx, `SELECT ri.id,ri.node_id,ri.kind,ri.stable_identity,o.valid_until,o.total_bytes,o.free_bytes,
		ri.kind<>'gpu' OR `+declaredGPUFilter+`,CASE WHEN ri.kind IN('ram','disk') THEN o.evidence_json END
		FROM resource_instances ri
		LEFT JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=ri.id ORDER BY id DESC LIMIT 1)
		WHERE ri.admin_state='enabled' AND ri.kind IN('gpu','cpu','ram','disk') ORDER BY ri.id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var resourceID, nodeID, kind, identity string
		var valid sql.NullString
		var total, free sql.NullInt64
		var declared bool
		var evidence sql.NullString
		if err = rows.Scan(&resourceID, &nodeID, &kind, &identity, &valid, &total, &free, &declared, &evidence); err != nil {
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
			m.gpus[nodeID] = append(m.gpus[nodeID], planGPU{id: resourceID, nodeID: nodeID, device: identity, fresh: fresh, total: total, free: free})
			if m.devices[identity] == nil {
				m.devices[identity] = &planDevice{}
			}
			continue
		}
		filesystem := ""
		if kind == "disk" {
			filesystem = identity
		}
		key := capKey{nodeID, kind, filesystem}
		if _, seen := m.capacity[key]; seen || !fresh {
			continue
		}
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
		e.persistent,e.checkpointable,e.preemptible,e.state,e.project_scope_id,COALESCE(e.task_scope_id,e.queue_scope_id,e.project_scope_id),COALESCE(e.started_at,''),
		EXISTS(SELECT 1 FROM gang_members gm WHERE gm.execution_id=e.id),
		COALESCE((SELECT MIN(CASE WHEN COALESCE(rr.policy_json::jsonb->>'on_unattributed_activity','wait')='allow' THEN 1 ELSE 0 END)
			FROM resource_requests rr WHERE rr.execution_id=e.id AND rr.request_type='exclusive' AND rr.kind='gpu'),0),
		COALESCE(u.ram_held_bytes,u.ram_bytes),u.disk_written_bytes,u.cpu_millis,u.observed_at,
		COALESCE((SELECT (rr.constraints_json::jsonb->>'min_quantity')::bigint FROM resource_requests rr WHERE rr.execution_id=e.id AND rr.request_type='capacity' AND rr.kind='cpu' AND rr.constraints_json::jsonb->>'min_quantity' IS NOT NULL),-1),
		e.queue_scope_id,e.task_scope_id,e.argv_json,COALESCE(a.started_at,''),a.exited_at IS NOT NULL,e.ports_json,COALESCE(l.store_id,'')
		FROM leases l JOIN executors x ON x.id=l.executor_id JOIN execution_requests e ON e.id=l.execution_id
		LEFT JOIN attempts a ON a.id=l.attempt_id LEFT JOIN attempt_usage u ON u.attempt_id=l.attempt_id
		WHERE l.state IN `+liveLeaseStates+` ORDER BY l.id`)
	if err != nil {
		return err
	}
	type usage struct {
		ram, disk, cpu sql.NullInt64
		at             sql.NullString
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
			&l.persistent, &checkpointable, &preemptible, &executionState, &l.projectID, &l.label, &started, &l.gang, &l.allowsUnattributed,
			&u.ram, &u.disk, &u.cpu, &u.at, &l.cpuMin, &l.queueID, &l.taskID, &l.argvJSON, &l.attemptStarted, &l.attemptExited, &portsRaw, &l.storeID); err != nil {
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
		l.victim = live && (l.persistent || l.bench && checkpointable && preemptible)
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
		if l == nil {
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
		at, parseErr := time.Parse(time.RFC3339Nano, u.at.String)
		if !running[l.id] || !u.at.Valid || parseErr != nil || m.stamp.Sub(at) > usageFreshness {
			continue
		}
		for _, key := range sortedCapKeys(l.capacity) {
			switch {
			case key.kind == "ram" && u.ram.Valid:
				l.used[key] = min(u.ram.Int64, l.capacity[key])
			case key.kind == "cpu" && u.cpu.Valid:
				l.used[key] = min(u.cpu.Int64, l.capacity[key])
			}
		}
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
	made, err := tx.QueryContext(ctx, `SELECT y.node_id,MAX(y.requested_at::timestamptz) FROM yield_terminations y
		JOIN execution_requests e ON e.id=substring(y.reason FROM '^`+roomFor+`(\S+)') AND e.state='waiting'
		WHERE y.requested_at::timestamptz>$1::timestamptz GROUP BY y.node_id`, m.stamp.Add(-roomGrace).Format(time.RFC3339Nano))
	if err != nil {
		return err
	}
	defer made.Close()
	m.roomMade = map[string]time.Time{}
	for made.Next() {
		var node string
		var at time.Time
		if err = made.Scan(&node, &at); err != nil {
			return err
		}
		m.roomMade[node] = at
	}
	if err = made.Err(); err != nil {
		return err
	}
	m.roomKills = map[[2]string]roomKills{}
	err = eachRow(ctx, tx, `SELECT substring(y.reason FROM '^`+roomFor+`(\S+)'),y.node_id,COUNT(DISTINCT date_trunc('minute',y.requested_at::timestamptz)),MAX(y.requested_at::timestamptz)
		FROM yield_terminations y WHERE y.reason LIKE '`+roomFor+`%' AND y.requested_at::timestamptz>$1::timestamptz GROUP BY 1,2`,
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

func (m *planModel) available(key capKey, c planCapacity, freed func(string) bool, persistent bool) (int64, bool) {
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
		if key.kind == "cpu" {
			reserved += l.cpuCounted(quantity, used, measured, persistent)
			continue
		}
		counted := quantity
		if key.kind == "ram" && l.ramExpected > 0 && measured && len(l.devices) == 0 {
			counted = min(quantity, max(used, l.ramExpected))
		}
		reserved += counted
		outstanding += counted - used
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

const cpuHeadroom = 250

func (l *planLease) cpuCounted(quantity, used int64, measured, persistent bool) int64 {
	switch {
	case !persistent && l.persistent:
		return 0
	case persistent && !l.persistent:
		return quantity
	case l.cpuMin >= 0:
		return min(l.cpuMin, quantity)
	case measured:
		return min(quantity, used+used/4+cpuHeadroom)
	case l.cpuExpected > 0:
		return min(quantity, l.cpuExpected)
	}
	return quantity
}

func noneFreed(string) bool { return false }
func allFreed(string) bool  { return true }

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
	taken := map[string]bool{}
	for _, d := range demand.gpus {
		var chosen int64
		var external, unattributed, stale, leased, held, lowMemory, owned bool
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
			if !released && (!g.free.Valid || g.free.Int64 < d.constraints.MinFree) {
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
			f.fail("insufficient_"+c.kind, fmt.Sprintf("%s: no observed %s", node, name), false)
			continue
		}
		available, known := m.available(key, row, freed, demand.persistent)
		if !known {
			f.fail("insufficient_"+c.kind, fmt.Sprintf("%s: %s is not observed", node, name), false)
			continue
		}
		available -= ov.capacity[key] + f.chosen(key)
		heldNote := ""
		if held := ov.capacity[key]; held > 0 {
			amount := formatBytes(held)
			if c.kind == "cpu" {
				amount = formatMillis(held) + " CPU"
			}
			var by []string
			for _, id := range ov.takers[key] {
				by = append(by, m.waiterLabel(id))
			}
			heldNote = " (" + amount + " held for " + strings.Join(unique(by), ", ") + ")"
		}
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
		if c.kind == "cpu" {
			f.fail("insufficient_cpu", fmt.Sprintf("%s: %s CPU needed, %s free%s", node, formatMillis(c.quantity), formatMillis(have), heldNote), false)
		} else if c.kind == "ram" && row.floor > 0 {
			f.fail("insufficient_ram", fmt.Sprintf("%s: %s ram needed, %s free (%s kept free on the node)%s", node, formatBytes(c.quantity), formatBytes(have), formatBytes(row.floor), heldNote), false)
		} else if c.kind == "disk" && row.growth > 0 {
			f.fail("insufficient_disk", fmt.Sprintf("%s: %s %s needed, %s free (%s kept free for what runs there: its writes in the last hour)%s", node, formatBytes(c.quantity), name, formatBytes(have), formatBytes(row.growth), heldNote), false)
		} else {
			f.fail("insufficient_"+c.kind, fmt.Sprintf("%s: %s %s needed, %s free%s", node, formatBytes(c.quantity), name, formatBytes(have), heldNote), false)
		}
	}
	if demand.chooseStore {
		m.chooseStore(&f, node, demand, ov, freed)
	}
	return f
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
	if ca, cb := m.cpuLeft(a, ov), m.cpuLeft(b, ov); ca != cb {
		return ca > cb
	}
	return a.node < b.node
}

func (m *planModel) cpuLeft(f planFit, ov planOverlay) float64 {
	key := capKey{f.node, "cpu", ""}
	row, ok := m.capacity[key]
	if !ok || !row.total.Valid || row.total.Int64 <= 0 {
		return 0
	}
	available, _ := m.available(key, row, noneFreed, true)
	available -= ov.capacity[key] + f.chosen(key)
	return float64(available) / float64(row.total.Int64)
}

type planWait struct {
	reason, node, message string
}

type planSlot struct {
	executor planExecutor
	rank     int
	fit      planFit
}

type planPlacement struct {
	slots    []planSlot
	terminal string
	wait     planWait
	victims  []*planLease
	move     *planMove
	replan   *inputsReplan
}

type planner struct {
	m        *planModel
	ov       planOverlay
	room     bool
	victims  map[string]bool
	holds    []planHold
	anyReach bool
	want     *gangLinks
	missing  map[[2]string]bool
	measure  map[[2]string]bool

	claimed map[string][]planClaim

	persistentStays bool
}

func (p *planner) reachesAll(node string, others map[string]bool) bool {
	if p.anyReach {
		return true
	}
	for other := range others {
		if !p.m.reach[fabricPair(node, other)] {
			return false
		}
		if p.want != nil {
			if v := p.m.linkMeets(node, other, p.want); !v.met {
				for _, l := range v.missing {
					if p.missing != nil {
						p.missing[l] = true
					}
				}
				return false
			}
		}
	}
	return true
}

func fabricPair(a, b string) [2]string {
	if b < a {
		a, b = b, a
	}
	return [2]string{a, b}
}

func newPlanner(m *planModel, room bool) *planner {
	return &planner{m: m, ov: newOverlay(), room: room, victims: map[string]bool{}, measure: map[[2]string]bool{}, claimed: map[string][]planClaim{}}
}

const unknownRunTime = time.Hour

func (c *planCandidate) class() int {
	switch {
	case c.execution.Persistent:
		return 2
	case c.bench:
		return 1
	}
	return 0
}

func (c *planCandidate) due() time.Time {
	run := c.endsIn
	if run <= 0 {
		run = unknownRunTime
	}
	return c.submitted.Add(run)
}

func (p *planner) order(candidates []*planCandidate, visit func(*planCandidate) (bool, error)) error {
	remaining := append([]*planCandidate(nil), candidates...)
	latest := make(map[*planCandidate]time.Time, len(candidates))
	for _, c := range candidates {
		if at, ok := c.mustStartBy(p.m.stamp); ok {
			latest[c] = at
		}
	}
	for len(remaining) != 0 {
		best := 0
		for i := 1; i < len(remaining); i++ {
			a, b := remaining[i].execution, remaining[best].execution
			if ca, cb := remaining[i].class(), remaining[best].class(); ca != cb {
				if ca < cb {
					best = i
				}
				continue
			}
			if remaining[i].class() == 0 {
				la, hasA := latest[remaining[i]]
				lb, hasB := latest[remaining[best]]
				if hasA != hasB {
					if hasA {
						best = i
					}
					continue
				}
				if hasA && !la.Equal(lb) {
					if la.Before(lb) {
						best = i
					}
					continue
				}
				if da, db := remaining[i].due(), remaining[best].due(); !da.Equal(db) {
					if da.Before(db) {
						best = i
					}
					continue
				}
			}
			at, bt := remaining[i].submitted, remaining[best].submitted
			if !at.Equal(bt) {
				if at.Before(bt) {
					best = i
				}
				continue
			}
			if a.ID < b.ID {
				best = i
			}
		}
		c := remaining[best]
		remaining = append(remaining[:best], remaining[best+1:]...)
		stop, err := visit(c)
		if err != nil || stop {
			return err
		}
	}
	return nil
}

func (p *planner) slotsFor(selector string, gang bool) []planExecutor {
	var slots []planExecutor
	at := map[string]int{}
	for _, e := range p.m.executors {
		if !selectors.Matches(selector, e.nodeID, e.attributes) || gang && !p.m.routing[e.nodeID] {
			continue
		}
		i, seen := at[e.nodeID]
		if !seen {
			at[e.nodeID] = len(slots)
			slots = append(slots, e)
			continue
		}
		if p.m.engineFailing[slots[i].id] != "" && p.m.engineFailing[e.id] == "" {
			slots[i] = e
		}
	}
	return slots
}

func (p *planner) place(c *planCandidate) planPlacement {
	placement, start := p.decide(c)
	if len(placement.slots) == 0 && placement.terminal == "" {
		placement.wait.message += p.deadlineNote(c, start)
		if c.nodeFromInputs && placement.replan == nil {
			placement.wait.message += p.pinNote(c) + copiesNote(c)
		}
	}
	return placement
}

func copiesNote(c *planCandidate) string {
	here := selectors.Node(c.selectorJSON)
	var notes []string
	for _, in := range c.inputCosts {
		objects := map[string]bool{}
		read := ""
		var elsewhere []string
		for _, cp := range in.Copies {
			objects[cp.Object] = true
			if cp.Node == here && read == "" {
				read = cp.Object
			}
		}
		if len(objects) < 2 || read == "" {
			continue
		}
		for _, cp := range in.Copies {
			if cp.Object != read {
				elsewhere = append(elsewhere, cp.Object+" on "+cp.Node)
			}
		}
		notes = append(notes, fmt.Sprintf("input %s is read on %s from %s (the same files are also %s)", in.Name, here, read, strings.Join(elsewhere, ", ")))
	}
	if len(notes) == 0 {
		return ""
	}
	return "; " + strings.Join(notes, "; ")
}

func (p *planner) pinNote(c *planCandidate) string {
	note := "; on " + selectors.Node(c.selectorJSON) + " for its inputs: other nodes are weighed by when it would end there"
	if next := c.replannedAt.Add(replanSettle); next.After(p.m.stamp) {
		note += " again in about " + formatAbout(next.Sub(p.m.stamp))
	} else {
		note += " at every pass"
	}
	return note
}

func (p *planner) decide(c *planCandidate) (planPlacement, time.Time) {
	p.want = c.links
	defer func() { p.want = nil }()
	ranks := c.ranks
	if c.gangID == "" {
		ranks = []planRank{{rank: 0, candidate: c.executionCandidate, demand: c.demand}}
	}
	if c.gangID != "" && p.m.policy.GangSegmentPrefix == "" {
		return planPlacement{wait: planWait{reason: "no_fabric", message: "a gang's members meet on a segment of the fabric: the daemon has no [fabric] segment_prefix"}}, time.Time{}
	}
	options := make([][]planExecutor, len(ranks))
	for i, r := range ranks {
		options[i] = p.slotsFor(r.candidate.selectorJSON, c.gangID != "")
		if len(options[i]) == 0 {
			message := "no live executor matches the executor labels"
			if c.gangID != "" {
				message = "no live executor on a node that routes on the fabric (runs FRR) matches the executor labels"
			}
			return planPlacement{wait: planWait{reason: "no_executor", message: rankPrefix(c, r) + message}}, time.Time{}
		}
	}
	if c.pending {
		return p.holdForPending(c, ranks, options)
	}
	if c.execution.Persistent {
		if wait, kept := p.keepOffRoomMade(options); kept {
			return planPlacement{wait: wait}, time.Time{}
		}
	}
	if placement, done := p.planOutput(c, ranks, options); done {
		return placement, time.Time{}
	}
	if placement, done := p.planInputsNode(c, ranks); done {
		return placement, time.Time{}
	}
	if c.inputsWait != "" {
		return planPlacement{wait: planWait{reason: "inputs_not_ready", message: c.inputsWait}}, time.Time{}
	}
	if c.storeWait != "" {
		return planPlacement{wait: planWait{reason: "store_moving", message: c.storeWait}}, time.Time{}
	}
	if notBefore, ok := instant.Parse(deref(c.execution.NotBefore)); ok && notBefore.After(p.m.stamp) {
		return p.notYet(c, ranks, options, notBefore)
	}
	ov := p.overlayFor(c)
	if slots, ok := p.assign(ranks, options, ov, noneFreed); ok {
		p.commit(c, slots)
		return planPlacement{slots: slots}, time.Time{}
	}
	if c.gangID == "" {
		terminal, reason := true, ""
		for _, e := range options[0] {
			f := p.m.fit(e.nodeID, ranks[0].demand, ov, noneFreed)
			terminal = terminal && f.terminal
			reason = f.reason
		}
		if terminal {
			return planPlacement{terminal: reason}, time.Time{}
		}
	}
	p.missing = map[[2]string]bool{}
	p.m.growthGone = true
	target, transient := p.assign(ranks, options, newOverlay(), allFreed)
	p.m.growthGone = false
	if !transient && len(ranks) > 1 && p.want != nil {
		missing, want := p.missing, p.want
		p.want = nil
		_, fits := p.assign(ranks, options, newOverlay(), allFreed)
		p.want = want
		if fits {
			if len(missing) > 0 {
				for l := range missing {
					p.measure[l] = true
				}
				return planPlacement{wait: planWait{reason: "fabric_unmeasured", message: "no measurement yet says the links between the nodes that could hold its members are " + want.describe() + "; samples of them are asked for"}}, time.Time{}
			}
			return planPlacement{wait: planWait{reason: "fabric_links_short", message: "the links between the nodes that could hold its members are measured short of " + want.describe()}}, time.Time{}
		}
	}
	if !transient && len(ranks) > 1 {
		p.anyReach = true
		_, fits := p.assign(ranks, options, newOverlay(), allFreed)
		p.anyReach = false
		if fits {
			return planPlacement{wait: planWait{reason: "fabric_partitioned", message: "the nodes that could hold its members do not all reach each other on the fabric now (no fresh handshake both ways)"}}, time.Time{}
		}
	}
	if !transient && len(ranks) == 1 && selectors.Node(c.selectorJSON) == "" {
		if w, never := p.neverHeld(ranks[0].demand, options[0]); never {
			return planPlacement{wait: w}, time.Time{}
		}
	}
	if !transient {
		f := p.m.fit(options[0][0].nodeID, ranks[0].demand, ov, noneFreed)
		if f.ok || f.reason == "held_for_earlier" || f.reason == "gpu_leased" {
			f = p.m.fit(options[0][0].nodeID, ranks[0].demand, newOverlay(), allFreed)
		}
		message := f.message
		if f.ok || f.reason == "" {
			message = "no node can hold every rank at once"
		}
		message += p.passedOver(ranks[0].demand, options[0], map[string]bool{f.node: true})
		return planPlacement{wait: planWait{reason: f.reason, node: f.node, message: rankPrefix(c, ranks[0]) + message}}, time.Time{}
	}
	var others [][]planSlot
	if len(ranks) == 1 {
		target, others = p.byEarliestStart(c, ranks, options[0], target)
	}
	var stuck planWait
	if !p.onlyNotBeforeInTheWay(c, ranks, options) {
		stuck = p.stillShort(c, ranks, target, ov)
	}
	if p.room && !p.onlyNotBeforeInTheWay(c, ranks, options) {
		var victims []*planLease
		var slots []planSlot
		ok := false
		if stuck.reason == "" {
			victims, slots, ok = p.makeRoom(c, ranks, target, ov)
		}
		for i := 0; !ok && i < len(others); i++ {
			victims, slots, ok = p.makeRoom(c, ranks, others[i], ov)
		}
		if ok {
			for _, v := range victims {
				p.victims[v.id] = true
			}
			for _, s := range slots {
				p.ov.take(s.fit, c.execution.ID)
			}
			var killed, suspended []string
			for _, v := range victims {
				if v.persistent {
					killed = append(killed, p.m.leaseLabel(v.id))
				} else {
					suspended = append(suspended, p.m.leaseLabel(v.id))
				}
			}
			var doing []string
			if len(killed) != 0 {
				doing = append(doing, "killing "+strings.Join(killed, ", "))
			}
			if len(suspended) != 0 {
				doing = append(doing, "suspending "+strings.Join(suspended, ", "))
			}
			return planPlacement{victims: victims, wait: planWait{reason: "making_room", node: slots[0].fit.node, message: strings.Join(doing, "; ") + " to make room"}}, time.Time{}
		}
	}
	start, gone, known := p.startFreeing(c, ranks, target)
	if !known {
		start = p.m.stamp
	}
	all := p.overlayAt(c, start)
	var wait planWait
	for i, slot := range target {
		f := p.m.fit(slot.fit.node, ranks[i].demand, all, noneFreed)
		held := f
		if known {
			held = p.heldPart(f, ranks[i].demand, all, gone[i])
			p.claim(c, start, gone[i])
		}
		p.holds = append(p.holds, planHold{from: start, fit: held, by: c.execution.ID})
		if wait.reason == "" && !f.ok {
			wait = planWait{reason: f.reason, node: f.node, message: rankPrefix(c, ranks[i]) + f.message}
		}
	}
	if stuck.reason != "" {
		message := stuck.message + ", so none is stopped for it"
		if wait.reason != stuck.reason && wait.message != "" {
			message += "; and " + wait.message
		}
		wait = planWait{reason: stuck.reason, node: stuck.node, message: message}
	}
	if len(target) > 0 {
		used := map[string]bool{}
		for _, slot := range target {
			used[slot.fit.node] = true
		}
		wait.message += p.passedOver(ranks[0].demand, options[0], used)
		for _, node := range slices.Sorted(maps.Keys(used)) {
			k := p.m.roomKills[[2]string{c.execution.ID, node}]
			if until := k.until(); p.m.stamp.Before(until) {
				wait.message += fmt.Sprintf("; persistent work on %s was killed for it %d time(s) in the last %s, the last at %s, and is not killed for it again before %s",
					node, k.times, formatAbout(roomKillsWindow), formatInstant(k.last, time.UTC), formatInstant(until, time.UTC))
			}
		}
	}
	if start.After(p.m.stamp) {
		wait.message += "; expected to start in about " + formatAbout(start.Sub(p.m.stamp)) +
			" by estimated run times, and work expected to end before then may use what it holds"
	}
	if !known {
		start = time.Time{}
	}
	return planPlacement{wait: wait}, start
}

func (p *planner) byEarliestStart(c *planCandidate, ranks []planRank, slots []planExecutor, target []planSlot) ([]planSlot, [][]planSlot) {
	type option struct {
		slots []planSlot
		start time.Time
		known bool
	}
	options := []option{{slots: target}}
	options[0].start, options[0].known = p.startAt(c, ranks, target)
	seen := map[string]bool{target[0].fit.node: true}
	for _, e := range slots {
		if seen[e.nodeID] {
			continue
		}
		seen[e.nodeID] = true
		p.m.growthGone = true
		f := p.m.fit(e.nodeID, ranks[0].demand, newOverlay(), allFreed)
		p.m.growthGone = false
		if !f.ok {
			continue
		}
		o := option{slots: []planSlot{{executor: e, rank: ranks[0].rank, fit: f}}}
		o.start, o.known = p.startAt(c, ranks, o.slots)
		options = append(options, o)
	}
	sort.SliceStable(options, func(i, j int) bool {
		a, b := options[i], options[j]
		if a.known != b.known {
			return a.known
		}
		return a.known && a.start.Before(b.start)
	})
	others := make([][]planSlot, 0, len(options)-1)
	for _, o := range options[1:] {
		others = append(others, o.slots)
	}
	return options[0].slots, others
}

func (p *planner) passedOver(demand planDemand, slots []planExecutor, used map[string]bool) string {
	seen := map[string]bool{}
	var notes []string
	for _, e := range slots {
		if used[e.nodeID] || seen[e.nodeID] {
			continue
		}
		seen[e.nodeID] = true
		f := p.m.fit(e.nodeID, demand, newOverlay(), allFreed)
		switch {
		case f.ok:
			if now := p.m.fit(e.nodeID, demand, p.ov, noneFreed); !now.ok && now.first != "" {
				notes = append(notes, now.first)
			}
			continue
		case f.reason == "insufficient_gpu", f.reason == "insufficient_cpu", f.reason == "insufficient_ram":
			notes = append(notes, f.first)
			continue
		}
		notes = append(notes, fmt.Sprintf("%s is passed over (%s)", e.nodeID, strings.TrimPrefix(f.message, e.nodeID+": ")))
	}
	if len(notes) == 0 {
		return ""
	}
	return "; " + strings.Join(notes, "; ")
}

func (p *planner) keepOffRoomMade(options [][]planExecutor) (planWait, bool) {
	for i := range options {
		var nodes []string
		options[i] = slices.DeleteFunc(slices.Clone(options[i]), func(e planExecutor) bool {
			if _, made := p.m.roomMade[e.nodeID]; made {
				nodes = append(nodes, e.nodeID)
				return true
			}
			return false
		})
		if len(options[i]) == 0 {
			nodes = unique(nodes)
			sort.Strings(nodes)
			until := time.Time{}
			for _, node := range nodes {
				if at := p.m.roomMade[node].Add(roomGrace); at.After(until) {
					until = at
				}
			}
			return planWait{reason: "room_made", node: nodes[0], message: strings.Join(nodes, ", ") + ": persistent work there was killed for finite work, which is given the room first; persistent work may start there again from " + formatInstant(until, time.UTC)}, true
		}
	}
	return planWait{}, false
}

func (p *planner) notYet(c *planCandidate, ranks []planRank, options [][]planExecutor, notBefore time.Time) (planPlacement, time.Time) {
	zone := notBefore.Location()
	wait := planWait{reason: "not_before", message: "not admitted before its not_before " + formatInstant(notBefore, zone)}
	if notBefore.Sub(p.m.stamp) > notBeforeHold {
		wait.message += "; nothing is held for it before " + formatInstant(notBefore.Add(-notBeforeHold), zone)
		return planPlacement{wait: wait}, notBefore
	}
	all := p.overlayAt(c, notBefore)
	endsBy := func(id string) bool {
		end, known := p.m.leaseEnds[id]
		return known && !end.After(notBefore)
	}
	target, ok := p.assign(ranks, options, all, endsBy)
	if !ok {
		if target, ok = p.assign(ranks, options, newOverlay(), allFreed); !ok {
			wait.message += "; no node can hold it, so nothing is held for it"
			return planPlacement{wait: wait}, time.Time{}
		}
	}
	start, known := p.startAt(c, ranks, target)
	if !known || start.Before(notBefore) {
		start = notBefore
	}
	all = p.overlayAt(c, start)
	whole := true
	for i, slot := range target {
		f := p.m.fit(slot.fit.node, ranks[i].demand, all, noneFreed)
		whole = whole && f.ok
		node := map[string]bool{slot.fit.node: true}
		gone := map[string]bool{}
		for _, id := range p.m.leaseIDs {
			if end, ends := p.givesBack(id); ends && !end.After(start) && p.reaches(p.m.leases[id], node) {
				gone[id] = true
			}
		}
		p.holds = append(p.holds, planHold{from: start, fit: p.heldPart(f, ranks[i].demand, all, gone), by: c.execution.ID, notBefore: true})
		if known {
			p.claim(c, start, gone)
		}
	}
	wait.node = target[0].fit.node
	held := "what it needs on " + wait.node + " is held for it"
	if !whole {
		held = "it is to run on " + wait.node + ", where what of it is free now is held for it"
	}
	wait.message += "; " + held + ": only work expected to end by " + formatInstant(start, zone) + " may use it"
	if !known {
		return planPlacement{wait: wait}, time.Time{}
	}
	return planPlacement{wait: wait}, start
}

const staleDeadline = 12 * time.Hour

func (c *planCandidate) deadline(stamp time.Time, value *string) (time.Time, bool) {
	t, ok := instant.Parse(deref(value))
	if !ok || stamp.Sub(t) > staleDeadline {
		return time.Time{}, false
	}
	return t, true
}

func (c *planCandidate) mustStartBy(stamp time.Time) (time.Time, bool) {
	at, ok := c.deadline(stamp, c.execution.StartBy)
	if finishBy, has := c.deadline(stamp, c.execution.FinishBy); has {
		finishBy = finishBy.Add(-c.endsIn)
		if !ok || finishBy.Before(at) {
			at, ok = finishBy, true
		}
	}
	return at, ok
}

func (p *planner) deadlineNote(c *planCandidate, start time.Time) string {
	var notes []string
	if startBy, ok := c.deadline(p.m.stamp, c.execution.StartBy); ok {
		switch {
		case p.m.stamp.After(startBy):
			notes = append(notes, "its start_by "+formatInstant(startBy, startBy.Location())+" has passed")
		case !start.IsZero() && start.After(startBy):
			notes = append(notes, "expected to start after its start_by "+formatInstant(startBy, startBy.Location()))
		}
	}
	if finishBy, ok := c.deadline(p.m.stamp, c.execution.FinishBy); ok {
		begin := start
		if begin.IsZero() {
			begin = p.m.stamp
		}
		switch {
		case p.m.stamp.After(finishBy):
			notes = append(notes, "its finish_by "+formatInstant(finishBy, finishBy.Location())+" has passed")
		case c.endsIn > 0 && begin.Add(c.endsIn).After(finishBy):
			notes = append(notes, "expected to end after its finish_by "+formatInstant(finishBy, finishBy.Location())+" by estimated run times")
		}
	}
	if len(notes) == 0 {
		return ""
	}
	return "; " + strings.Join(notes, "; ")
}

func formatInstant(t time.Time, zone *time.Location) string {
	return t.In(zone).Format("2006-01-02 15:04 -07:00")
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

type planHold struct {
	from      time.Time
	fit       planFit
	by        string
	notBefore bool
}

func (p *planner) overlayFor(c *planCandidate) planOverlay {
	return p.overlayHolding(c, func(planHold) bool { return true })
}

func (p *planner) overlayHolding(c *planCandidate, keep func(planHold) bool) planOverlay {
	return p.overlayHoldingFrom(c, p.m.stamp, keep)
}

func (p *planner) overlayAt(c *planCandidate, start time.Time) planOverlay {
	return p.overlayHoldingFrom(c, start, func(planHold) bool { return true })
}

func (p *planner) overlayHoldingFrom(c *planCandidate, start time.Time, keep func(planHold) bool) planOverlay {
	if len(p.holds) == 0 || c != nil && c.execution.Persistent {
		return p.ov
	}
	var end time.Time
	if c != nil && c.endsIn > 0 {
		end = start.Add(c.endsIn)
	}
	ov := p.ov.clone()
	for _, h := range p.holds {
		if keep(h) && (end.IsZero() || end.After(h.from)) {
			ov.take(h.fit, h.by)
		}
	}
	return ov
}

func (p *planner) onlyNotBeforeInTheWay(c *planCandidate, ranks []planRank, options [][]planExecutor) bool {
	held := false
	for _, h := range p.holds {
		held = held || h.notBefore
	}
	if !held {
		return false
	}
	ov := p.overlayHolding(c, func(h planHold) bool { return !h.notBefore })
	_, ok := p.assign(ranks, options, ov, noneFreed)
	return ok
}

func (p *planner) startAt(c *planCandidate, ranks []planRank, target []planSlot) (time.Time, bool) {
	start, _, known := p.startFreeing(c, ranks, target)
	return start, known
}

func (p *planner) startFreeing(c *planCandidate, ranks []planRank, target []planSlot) (time.Time, []map[string]bool, bool) {
	start := p.m.stamp
	gones := make([]map[string]bool, len(target))
	for i, slot := range target {
		node := map[string]bool{slot.fit.node: true}
		var inTheWay []string
		for _, id := range p.m.leaseIDs {
			if p.reaches(p.m.leases[id], node) {
				inTheWay = append(inTheWay, id)
			}
		}
		run := c.finiteRun()
		sort.SliceStable(inTheWay, func(a, b int) bool {
			ea, ka := p.givesBackFor(inTheWay[a], run)
			eb, kb := p.givesBackFor(inTheWay[b], run)
			if ka != kb {
				return ka
			}
			return ea.Before(eb)
		})
		gone := map[string]bool{}
		freed := func(id string) bool { return gone[id] }
		settled := p.m.stamp.Add(growthSettles)
		fitsAt := func(at time.Time) bool {
			if at.Before(p.m.stamp) {
				at = p.m.stamp
			}
			p.m.growthGone = !at.Before(settled)
			defer func() { p.m.growthGone = false }()
			return p.m.fit(slot.fit.node, ranks[i].demand, p.overlayAt(c, at), freed).ok
		}
		settle := func(at time.Time) time.Time {
			for moved := true; moved; {
				moved = false
				for id := range gone {
					if t, _ := p.freeFrom(id, at, run); t.After(at) {
						at, moved = t, true
					}
				}
			}
			return at
		}
		at := p.m.stamp
		fits := fitsAt(at)
		for _, id := range inTheWay {
			if fits {
				break
			}
			end, known := p.givesBackFor(id, run)
			if (!known || end.After(settled)) && at.Before(settled) {
				if t := settle(settled); fitsAt(t) {
					at, fits = t, true
					break
				}
			}
			if !known {
				break
			}
			gone[id] = true
			if end.After(at) {
				at = end
			}
			at = settle(at)
			fits = fitsAt(at)
		}
		if !fits && at.Before(settled) {
			if t := settle(settled); fitsAt(t) {
				at, fits = t, true
			}
		}
		if !fits {
			return time.Time{}, nil, false
		}
		if at.After(start) {
			start = at
		}
		gones[i] = gone
	}
	return start, gones, true
}

func (p *planner) givesBack(id string) (time.Time, bool) {
	return p.givesBackFor(id, 0)
}

func (p *planner) givesBackFor(id string, run time.Duration) (time.Time, bool) {
	return p.freeFrom(id, time.Time{}, run)
}

func (p *planner) freeFrom(id string, from time.Time, run time.Duration) (time.Time, bool) {
	if l := p.m.leases[id]; p.persistentStays && l != nil && l.persistent && !l.terminating && !l.suspending {
		return time.Time{}, false
	}
	end, known := p.m.leaseEnds[id]
	claims := p.claimed[id]
	if len(claims) == 0 && from.IsZero() {
		return end, known
	}
	if !known {
		return time.Time{}, false
	}
	at := end
	if at.Before(from) {
		at = from
	}
	if len(claims) != 0 && at.Before(p.m.stamp) {
		at = p.m.stamp
	}
	for _, w := range claims {
		if !w.until.After(at) {
			continue
		}
		if run > 0 && !at.Add(run).After(w.from) {
			return at, true
		}
		at = w.until
	}
	return at, true
}

func (c *planCandidate) finiteRun() time.Duration {
	if c == nil || c.execution.Persistent {
		return 0
	}
	return c.endsIn
}

func (p *planner) claim(c *planCandidate, start time.Time, gone map[string]bool) {
	run := c.endsIn
	if run <= 0 {
		run = unknownRunTime
	}
	w := planClaim{from: start, until: start.Add(run)}
	for id := range gone {
		at, _ := slices.BinarySearchFunc(p.claimed[id], w, func(a, b planClaim) int { return a.from.Compare(b.from) })
		p.claimed[id] = slices.Insert(p.claimed[id], at, w)
	}
}

type planClaim struct {
	from, until time.Time
}

func (p *planner) heldPart(f planFit, demand planDemand, ov planOverlay, gone map[string]bool) planFit {
	if len(gone) == 0 {
		return f
	}
	freed := func(id string) bool { return gone[id] }
	others := ov.clone()
	for _, d := range f.devices {
		others.devices[d] = assignedRank
	}
	coming := int64(len(p.m.fit(f.node, demand, others, freed).devices))
	var count int64
	for _, d := range demand.gpus {
		count += d.count
	}
	keep := int(min(int64(len(f.devices)), max(0, count-coming)))
	held := f
	held.devices, held.gpus = f.devices[:keep:keep], f.gpus[:keep:keep]
	need := map[capKey]int64{}
	for _, c := range p.m.capacityDemands(f.node, demand) {
		need[capKey{f.node, c.kind, c.filesystem}] += c.quantity
	}
	held.capacity = nil
	for _, c := range f.capacity {
		if want, ok := need[c.key]; ok {
			row := p.m.capacity[c.key]
			now, _ := p.m.available(c.key, row, noneFreed, demand.persistent)
			then, _ := p.m.available(c.key, row, freed, demand.persistent)
			c.quantity = min(c.quantity, max(0, want-(then-now)))
		}
		if c.quantity > 0 {
			held.capacity = append(held.capacity, c)
		}
	}
	return held
}

func formatAbout(d time.Duration) string { return dbtx.FormatAbout(d) }

func rankPrefix(c *planCandidate, r planRank) string {
	if c.gangID == "" {
		return ""
	}
	return fmt.Sprintf("rank %d: ", r.rank)
}

const assignBudget = 20000

func (p *planner) assign(ranks []planRank, options [][]planExecutor, ov planOverlay, freed func(string) bool) ([]planSlot, bool) {
	order := make([]int, len(ranks))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return len(options[order[a]]) < len(options[order[b]]) })
	slots := make([]planSlot, len(ranks))
	nodes := map[string]bool{}
	for _, opts := range options {
		for _, e := range opts {
			nodes[e.nodeID] = true
		}
	}
	if len(nodes) < len(ranks) {
		return slots, false
	}
	budget := assignBudget
	used := map[string]bool{}
	var walk func(int, planOverlay) bool
	walk = func(depth int, ov planOverlay) bool {
		if depth == len(order) {
			return true
		}
		i := order[depth]
		var fits []planSlot
		for _, e := range options[i] {
			if budget--; budget < 0 {
				return false
			}
			if used[e.nodeID] || !p.reachesAll(e.nodeID, used) {
				continue
			}
			if f := p.m.fit(e.nodeID, ranks[i].demand, ov, freed); f.ok {
				fits = append(fits, planSlot{executor: e, rank: ranks[i].rank, fit: f})
			}
		}
		sort.SliceStable(fits, func(a, b int) bool { return p.m.better(fits[a].fit, fits[b].fit, ov) })
		for _, s := range fits {
			next := ov.clone()
			next.take(s.fit, assignedRank)
			used[s.executor.nodeID] = true
			slots[i] = s
			if walk(depth+1, next) {
				return true
			}
			delete(used, s.executor.nodeID)
		}
		return false
	}
	return slots, walk(0, ov)
}

func (p *planner) commit(c *planCandidate, slots []planSlot) {
	for _, s := range slots {
		p.ov.take(s.fit, c.execution.ID)
	}
}

func (p *planner) makeRoom(c *planCandidate, ranks []planRank, target []planSlot, ov planOverlay) ([]*planLease, []planSlot, bool) {
	held := p.contention(ranks, target, ov)
	pool := p.contended(p.victimPool(c, target), held)
	p.persistentStays = true
	start, _, known := p.startFreeing(c, ranks, target)
	p.persistentStays = false
	if known && start.Sub(p.m.stamp) <= roomPatience {
		pool = slices.DeleteFunc(pool, func(l *planLease) bool { return l.persistent && !l.terminating })
	}
	sort.SliceStable(pool, func(a, b int) bool {
		x, y := pool[a], pool[b]
		if gx, gy := x.suspending || x.terminating, y.suspending || y.terminating; gx != gy {
			return gx
		}
		if x.bench != y.bench {
			return x.bench
		}
		if x.gang != y.gang {
			return !x.gang
		}
		if hx, hy := held[x.id], held[y.id]; hx != hy {
			if hx.gpus != hy.gpus {
				return hx.gpus > hy.gpus
			}
			return hx.share > hy.share
		}
		if !x.startedAt.Equal(y.startedAt) {
			return x.startedAt.After(y.startedAt)
		}
		return x.id < y.id
	})
	fits := func(chosen map[string]bool) ([]planSlot, bool) {
		freed := func(leaseID string) bool { return chosen[leaseID] }
		slots := make([]planSlot, len(target))
		for i, s := range target {
			f := p.m.fit(s.fit.node, ranks[i].demand, ov, freed)
			if !f.ok {
				return nil, false
			}
			slots[i] = planSlot{executor: s.executor, rank: s.rank, fit: f}
		}
		return slots, true
	}
	chosen := map[string]bool{}
	var picked []*planLease
	slots, ok := fits(chosen)
	for _, l := range pool {
		if ok {
			break
		}
		chosen[l.id] = true
		picked = append(picked, l)
		slots, ok = fits(chosen)
	}
	if !ok {
		return nil, nil, false
	}
	for i := 0; i < len(picked); i++ {
		delete(chosen, picked[i].id)
		if s, still := fits(chosen); still {
			slots = s
			picked = append(picked[:i], picked[i+1:]...)
			i--
			continue
		}
		chosen[picked[i].id] = true
	}
	return picked, slots, true
}

func (p *planner) victimPool(c *planCandidate, target []planSlot) []*planLease {
	if c.execution.Persistent {
		return nil
	}
	var pool []*planLease
	nodes := map[string]bool{}
	for _, s := range target {
		nodes[s.fit.node] = true
	}
	for _, id := range p.m.leaseIDs {
		l := p.m.leases[id]
		if p.victims[id] || !(l.persistent || l.bench) || l.bench && c.bench || !(l.victim || l.suspending || l.terminating) || !p.reaches(l, nodes) {
			continue
		}
		if l.persistent && !l.terminating && p.m.stamp.Before(p.m.roomKills[[2]string{c.execution.ID, l.nodeID}].until()) {
			continue
		}
		pool = append(pool, l)
	}
	return pool
}

type leaseContention struct {
	gpus       int
	share      float64
	outweighed bool
}

func (p *planner) contention(ranks []planRank, target []planSlot, ov planOverlay) map[string]leaseContention {
	out := map[string]leaseContention{}
	for i, s := range target {
		node, demand := s.fit.node, ranks[i].demand
		f := p.m.fit(node, demand, ov, noneFreed)
		var want int64
		for _, d := range demand.gpus {
			want += d.count
		}
		gpuShort := int64(len(f.devices)) < want
		short := map[capKey]bool{}
		need := map[capKey]int64{}
		var scratch int64
		for _, c := range p.m.capacityDemands(node, demand) {
			if c.kind == "disk" && c.filesystem == "" {
				scratch += c.quantity
				continue
			}
			key := capKey{node, c.kind, c.filesystem}
			need[key] += c.quantity
			if f.chosen(key) < c.quantity {
				short[key] = true
			}
		}
		diskShort := f.reason == "insufficient_disk"
		ports := map[string]bool{}
		for _, host := range demand.ports {
			if id := p.m.portHolders[portKey(node, host)]; id != "" {
				ports[id] = true
			}
		}
		on := map[string]bool{node: true}
		for _, id := range p.m.leaseIDs {
			l := p.m.leases[id]
			if !p.reaches(l, on) {
				continue
			}
			k, holds := out[id], ports[id]
			k.outweighed = k.outweighed || ports[id]
			if gpuShort && len(l.devices) > 0 {
				k.gpus += len(l.devices)
				k.outweighed = k.outweighed || want >= int64(len(l.devices))
				holds = true
			}
			for key, q := range l.capacity {
				if q <= 0 || key.node != node || !(short[key] || diskShort && key.kind == "disk") || key.kind == "cpu" && l.persistent {
					continue
				}
				holds = true
				wanted := need[key]
				if key.kind == "disk" && diskShort {
					wanted += scratch
				}
				k.outweighed = k.outweighed || wanted*roomWorthShare >= q
				if row := p.m.capacity[key]; row.total.Valid && row.total.Int64 > 0 {
					k.share += float64(q) / float64(row.total.Int64)
				}
			}
			if holds {
				out[id] = k
			}
		}
	}
	return out
}

func (p *planner) contended(pool []*planLease, held map[string]leaseContention) []*planLease {
	return slices.DeleteFunc(pool, func(l *planLease) bool {
		k, holds := held[l.id]
		return !holds || l.persistent && !k.outweighed
	})
}

func (p *planner) stillShort(c *planCandidate, ranks []planRank, target []planSlot, ov planOverlay) planWait {
	pool := p.contended(p.victimPool(c, target), p.contention(ranks, target, ov))
	if len(pool) == 0 {
		return planWait{}
	}
	all := map[string]bool{}
	labels := make([]string, 0, 4)
	for i, l := range pool {
		all[l.id] = true
		switch {
		case i < 3:
			labels = append(labels, p.m.leaseLabel(l.id))
		case i == 3:
			labels = append(labels, fmt.Sprintf("%d more", len(pool)-3))
		}
	}
	for i, s := range target {
		if f := p.m.fit(s.fit.node, ranks[i].demand, ov, func(leaseID string) bool { return all[leaseID] }); !f.ok {
			return planWait{reason: f.reason, node: f.node, message: rankPrefix(c, ranks[i]) + f.message + " even without " + strings.Join(labels, ", ")}
		}
	}
	return planWait{}
}

func (p *planner) reaches(l *planLease, nodes map[string]bool) bool {
	if nodes[l.nodeID] {
		return true
	}
	for node := range nodes {
		for _, g := range p.m.gpus[node] {
			if slices.Contains(l.devices, g.device) {
				return true
			}
		}
	}
	return false
}

func loadPlanCandidates(ctx context.Context, tx *sql.Tx, m *planModel) ([]*planCandidate, error) {
	var candidates []*planCandidate
	var gangIDs []string
	err := eachRow(ctx, tx, `SELECT `+candidateColumns+`,COALESCE(gm.gang_id,'')
		FROM execution_requests e LEFT JOIN gang_members gm ON gm.execution_id=e.id
		WHERE e.state='waiting'
		AND NOT EXISTS (SELECT 1 FROM leases l WHERE l.execution_id=e.id AND l.state!='released')
		AND NOT EXISTS (
			SELECT 1 FROM admission_gates g
			WHERE g.scope_id IN(e.project_scope_id,e.queue_scope_id,e.task_scope_id) AND g.state!='open'
		)
		AND (gm.rank IS NULL OR gm.rank=0)
		ORDER BY e.submitted_at,e.id`, nil, func(rows *sql.Rows) error {
		c := &planCandidate{}
		if err := scanCandidate(rows, &c.executionCandidate, &c.gangID); err != nil {
			return err
		}
		c.bench = m.benchQueue != "" && c.execution.QueueScopeID != nil && *c.execution.QueueScopeID == m.benchQueue
		c.submitted, _ = time.Parse(time.RFC3339Nano, c.execution.SubmittedAt)
		if c.gangID != "" {
			gangIDs = append(gangIDs, c.gangID)
		}
		candidates = append(candidates, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	members := map[string][]gangMember{}
	if len(gangIDs) > 0 {
		err = eachRow(ctx, tx, `SELECT `+candidateColumns+`,gm.gang_id,gm.rank FROM gang_members gm JOIN execution_requests e ON e.id=gm.execution_id
			WHERE gm.gang_id=ANY($1::text[]) ORDER BY gm.gang_id,gm.rank`, []any{gangIDs}, func(rows *sql.Rows) error {
			var member gangMember
			var gangID string
			if err := scanCandidate(rows, &member.candidate, &gangID, &member.rank); err != nil {
				return err
			}
			members[gangID] = append(members[gangID], member)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	links := map[string]*gangLinks{}
	if len(gangIDs) > 0 {
		err = eachRow(ctx, tx, `SELECT id,COALESCE(max_rtt_ms,0),COALESCE(min_bytes_per_second,0),metered FROM execution_gangs WHERE id=ANY($1::text[])`, []any{gangIDs}, func(rows *sql.Rows) error {
			var id string
			var l gangLinks
			if err := rows.Scan(&id, &l.maxRTT, &l.minBytes, &l.metered); err != nil {
				return err
			}
			if !l.any() {
				links[id] = &l
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	for _, c := range candidates {
		c.links = links[c.gangID]
	}
	ids := make([]string, 0, len(candidates))
	for _, c := range candidates {
		ids = append(ids, c.execution.ID)
	}
	if err = loadInputsWaits(ctx, tx, candidates, ids); err != nil {
		return nil, err
	}
	if err = loadStoreMoveWaits(ctx, tx, candidates, ids); err != nil {
		return nil, err
	}
	if err = loadCandidateOutputs(ctx, tx, m, candidates, ids); err != nil {
		return nil, err
	}
	for _, gang := range members {
		for _, member := range gang {
			ids = append(ids, member.candidate.execution.ID)
		}
	}
	demands, err := loadDemandsTx(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	unnamed, err := storeUnnamedTx(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	var scopes []string
	for _, c := range candidates {
		scopes = append(scopes, c.execution.ProjectScopeID)
		if c.execution.TaskScopeID != nil {
			scopes = append(scopes, *c.execution.TaskScopeID)
		}
	}
	if err = m.loadLabels(ctx, tx, scopes); err != nil {
		return nil, err
	}
	for _, c := range candidates {
		task := c.execution.ProjectScopeID
		if c.execution.TaskScopeID != nil {
			task = *c.execution.TaskScopeID
		}
		c.label = m.labels[c.execution.ProjectScopeID] + "/" + m.labels[task]
		c.demand = demands[c.execution.ID]
		c.demand.persistent = c.execution.Persistent
		c.demand.chooseStore = unnamed[c.execution.ID]
		c.demand.project = c.execution.ProjectScopeID
		c.demand.container = selectors.Container(c.selectorJSON)
		if c.output != nil && c.output.home != nil {
			c.demand.homeNode, c.demand.homeStore = c.output.home.NodeID, c.output.home.StoreID
		}
		for _, member := range members[c.gangID] {
			demand := demands[member.candidate.execution.ID]
			demand.persistent = c.execution.Persistent
			demand.chooseStore = unnamed[member.candidate.execution.ID]
			demand.project = c.execution.ProjectScopeID
			demand.container = selectors.Container(member.candidate.selectorJSON)
			c.ranks = append(c.ranks, planRank{rank: member.rank, candidate: member.candidate, demand: demand})
		}
	}
	pending, err := loadPendingCandidates(ctx, tx, m)
	if err != nil {
		return nil, err
	}
	candidates = append(candidates, pending...)
	m.waiters = make(map[string]string, len(candidates))
	for _, c := range candidates {
		m.waiters[c.execution.ID] = c.label
		if c.pending {
			m.waiters[c.execution.ID] = c.label + " (not submitted yet)"
		}
	}
	return candidates, nil
}

func loadDemandsTx(ctx context.Context, tx *sql.Tx, executionIDs []string) (map[string]planDemand, error) {
	requests := map[string][]requestRow{}
	err := eachRow(ctx, tx, `SELECT execution_id,id,request_type,kind,quantity,filesystem,constraints_json,policy_json FROM resource_requests
		WHERE execution_id=ANY($1::text[]) ORDER BY execution_id,request_type DESC,id`, []any{executionIDs}, func(rows *sql.Rows) error {
		var executionID string
		var r requestRow
		if err := rows.Scan(&executionID, &r.ID, &r.Type, &r.Kind, &r.Quantity, &r.Filesystem, &r.Constraints, &r.Policy); err != nil {
			return err
		}
		requests[executionID] = append(requests[executionID], r)
		return nil
	})
	if err != nil {
		return nil, err
	}
	demands := make(map[string]planDemand, len(executionIDs))
	for _, id := range executionIDs {
		demands[id] = demandOf(requests[id])
	}
	err = eachRow(ctx, tx, `SELECT id,ports_json FROM execution_requests WHERE id=ANY($1::text[]) AND ports_json IS NOT NULL`, []any{executionIDs}, func(rows *sql.Rows) error {
		var id string
		var raw sql.NullString
		if err := rows.Scan(&id, &raw); err != nil {
			return err
		}
		ports, err := decodePorts(raw)
		if err != nil {
			return err
		}
		d := demands[id]
		for _, p := range ports {
			d.ports = append(d.ports, p.Host)
		}
		demands[id] = d
		return nil
	})
	return demands, err
}

func demandOf(requests []requestRow) planDemand {
	var d planDemand
	groups := map[string]int{}
	for _, r := range requests {
		if r.Type == "exclusive" {
			g := gpuDemand{count: r.Quantity}
			_ = json.Unmarshal([]byte(r.Constraints), &g.constraints)
			_ = json.Unmarshal([]byte(r.Policy), &g.policy)
			d.gpus = append(d.gpus, g)
			continue
		}
		var constraints map[string]int64
		_ = json.Unmarshal([]byte(r.Constraints), &constraints)
		key := r.Kind + "\x00" + r.Filesystem
		if i, ok := groups[key]; ok {
			d.capacity[i].quantity += r.Quantity
			d.capacity[i].minFreeAfter = max(d.capacity[i].minFreeAfter, constraints["min_free_after_bytes"])
			continue
		}
		groups[key] = len(d.capacity)
		d.capacity = append(d.capacity, capDemand{kind: r.Kind, filesystem: r.Filesystem, quantity: r.Quantity, minFreeAfter: constraints["min_free_after_bytes"]})
	}
	sort.SliceStable(d.capacity, func(i, j int) bool {
		if d.capacity[i].kind != d.capacity[j].kind {
			return d.capacity[i].kind < d.capacity[j].kind
		}
		return d.capacity[i].filesystem < d.capacity[j].filesystem
	})
	return d
}

const waitRefresh = 30 * time.Second

func saveWaitsTx(ctx context.Context, tx *sql.Tx, waits map[string]planWait, complete bool) error {
	rows, err := tx.QueryContext(ctx, `SELECT execution_id,reason_code,COALESCE(node_id,''),detail_json,updated_at FROM admission_waits`)
	if err != nil {
		return err
	}
	existing := map[string]planWait{}
	fresh := map[string]bool{}
	for rows.Next() {
		var executionID, detail, updated string
		var w planWait
		if err = rows.Scan(&executionID, &w.reason, &w.node, &detail, &updated); err != nil {
			rows.Close()
			return err
		}
		if at, parseErr := time.Parse(time.RFC3339Nano, updated); parseErr == nil && time.Since(at) < waitRefresh {
			fresh[executionID] = true
		}
		var d map[string]string
		_ = json.Unmarshal([]byte(detail), &d)
		w.message = d["message"]
		existing[executionID] = w
	}
	if err = rows.Close(); err != nil {
		return err
	}
	stamp := now()
	for executionID := range existing {
		if _, still := waits[executionID]; complete && !still {
			if _, err = tx.ExecContext(ctx, `DELETE FROM admission_waits WHERE execution_id=$1`, executionID); err != nil {
				return err
			}
		}
	}
	for executionID, w := range waits {
		if old, ok := existing[executionID]; ok && (old == w || fresh[executionID] && old.reason == w.reason && old.node == w.node) {
			continue
		}
		detail, _ := json.Marshal(map[string]string{"message": w.message})
		var node any
		if w.node != "" {
			node = w.node
		}
		since := stamp
		if old, ok := existing[executionID]; ok && old.reason == w.reason {
			if err = tx.QueryRowContext(ctx, `SELECT since FROM admission_waits WHERE execution_id=$1`, executionID).Scan(&since); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO admission_waits(execution_id,reason_code,node_id,detail_json,since,updated_at) VALUES($1,$2,$3,$4,$5,$6)
			ON CONFLICT(execution_id) DO UPDATE SET reason_code=excluded.reason_code,node_id=excluded.node_id,detail_json=excluded.detail_json,since=excluded.since,updated_at=excluded.updated_at`,
			executionID, w.reason, node, string(detail), since, stamp); err != nil {
			return err
		}
	}
	return nil
}

func saveNodeAlertsTx(ctx context.Context, tx *sql.Tx, m *planModel) error {
	current := map[[2]string]string{}
	for node, messages := range m.lowDisk {
		for _, message := range messages {
			filesystem, _, _ := strings.Cut(message, " has ")
			current[[2]string{node, filesystem}] = message
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT node_id,subject FROM node_alerts WHERE kind='disk_low_watermark'`)
	if err != nil {
		return err
	}
	existing := map[[2]string]bool{}
	for rows.Next() {
		var k [2]string
		if err = rows.Scan(&k[0], &k[1]); err != nil {
			rows.Close()
			return err
		}
		existing[k] = true
	}
	if err = rows.Close(); err != nil {
		return err
	}
	stamp := now()
	for k := range existing {
		if _, still := current[k]; still {
			continue
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM node_alerts WHERE node_id=$1 AND kind='disk_low_watermark' AND subject=$2`, k[0], k[1]); err != nil {
			return err
		}
		if err = appendCoordinationEventTx(ctx, tx, "disk_watermark_cleared", nil, "node", k[0], nil, map[string]string{"filesystem": k[1]}); err != nil {
			return err
		}
	}
	for k, message := range current {
		if existing[k] {
			continue
		}
		detail, _ := json.Marshal(map[string]string{"message": message})
		if _, err = tx.ExecContext(ctx, `INSERT INTO node_alerts(node_id,kind,subject,detail_json,since) VALUES($1,'disk_low_watermark',$2,$3,$4)`, k[0], k[1], string(detail), stamp); err != nil {
			return err
		}
		if err = appendCoordinationEventTx(ctx, tx, "disk_low_watermark", nil, "node", k[0], nil, map[string]string{"filesystem": k[1], "message": message}); err != nil {
			return err
		}
	}
	return nil
}

type AttemptUsage struct {
	RAMBytes, DiskWrittenBytes *int64
	CPUMillis                  *int64

	CPUPeakMillis, CPUTimeMillis, CPUCoveredMillis *int64

	RAMHeldBytes, RAMHeldPeakBytes *int64
}

func (s *Store) RecordAttemptUsage(ctx context.Context, attemptID string, u AttemptUsage) error {
	result, err := s.exec(ctx, `INSERT INTO attempt_usage(attempt_id,ram_bytes,disk_written_bytes,cpu_millis,observed_at,ram_peak_bytes,cpu_peak_millis,cpu_time_ms,cpu_covered_ms,ram_held_bytes,ram_held_peak_bytes)
		SELECT id,$1::bigint,$2::bigint,$3::bigint,$4,$1::bigint,GREATEST($3::bigint,$6::bigint),$7::bigint,$8::bigint,$9::bigint,GREATEST($9::bigint,$10::bigint) FROM attempts WHERE id=$5
		ON CONFLICT(attempt_id) DO UPDATE SET ram_bytes=COALESCE(excluded.ram_bytes,attempt_usage.ram_bytes),
			disk_written_bytes=COALESCE(excluded.disk_written_bytes,attempt_usage.disk_written_bytes),cpu_millis=COALESCE(excluded.cpu_millis,attempt_usage.cpu_millis),
			observed_at=CASE WHEN excluded.ram_bytes IS NULL AND excluded.cpu_millis IS NULL AND excluded.ram_held_bytes IS NULL THEN attempt_usage.observed_at ELSE excluded.observed_at END,
			ram_peak_bytes=GREATEST(attempt_usage.ram_peak_bytes,excluded.ram_peak_bytes),
			cpu_peak_millis=GREATEST(attempt_usage.cpu_peak_millis,excluded.cpu_peak_millis),
			cpu_time_ms=CASE WHEN excluded.cpu_covered_ms>=COALESCE(attempt_usage.cpu_covered_ms,0) THEN excluded.cpu_time_ms ELSE attempt_usage.cpu_time_ms END,
			cpu_covered_ms=GREATEST(attempt_usage.cpu_covered_ms,excluded.cpu_covered_ms),
			ram_held_bytes=COALESCE(excluded.ram_held_bytes,attempt_usage.ram_held_bytes),
			ram_held_peak_bytes=GREATEST(attempt_usage.ram_held_peak_bytes,excluded.ram_held_peak_bytes)`,
		u.RAMBytes, u.DiskWrittenBytes, u.CPUMillis, now(), attemptID, u.CPUPeakMillis, u.CPUTimeMillis, u.CPUCoveredMillis, u.RAMHeldBytes, u.RAMHeldPeakBytes)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

type AdmissionWait struct {
	ExecutionID string  `json:"execution_id"`
	Reason      string  `json:"reason"`
	NodeID      *string `json:"node_id,omitempty"`
	Message     string  `json:"message"`
	Since       string  `json:"since"`
}

func (s *Store) AdmissionWaits(ctx context.Context, executionIDs []string) (map[string]AdmissionWait, error) {
	waits := map[string]AdmissionWait{}
	err := eachRow(ctx, s.db, `SELECT execution_id,reason_code,node_id,detail_json,since FROM admission_waits WHERE execution_id=ANY($1::text[])`, []any{executionIDs}, func(rows *sql.Rows) error {
		var w AdmissionWait
		var detail string
		if err := rows.Scan(&w.ExecutionID, &w.Reason, &w.NodeID, &detail, &w.Since); err != nil {
			return err
		}
		var d map[string]string
		_ = json.Unmarshal([]byte(detail), &d)
		w.Message = d["message"]
		waits[w.ExecutionID] = w
		return nil
	})
	return waits, err
}

func formatBytes(n int64) string {
	return fmt.Sprintf("%.1f GiB", float64(n)/float64(1<<30))
}

func formatMillis(n int64) string {
	return fmt.Sprintf("%.1f", float64(n)/1000)
}

func unique(values []string) []string {
	seen := map[string]bool{}
	out := values[:0]
	for _, v := range values {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}
