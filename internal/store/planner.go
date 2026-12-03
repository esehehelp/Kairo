package store

// Admission planning. Every reserve and preemption call of every executor runs
// one deterministic pass over the whole installation: all waiting executions,
// all nodes with a live executor, every lease and claim. The pass, not the
// executor that happens to poll first, decides where each execution goes:
//
//   - order: what Kairo shortens is the sum of the finite executions'
//     completion times (there is no priority). Finite executions go first:
//     one with a start_by or finish_by first, the one that must start
//     soonest first (a finish_by less its estimated run time); then the
//     earliest submission plus estimated run time left (unknownRunTime when
//     nothing tells it): of work submitted together the shortest first,
//     which makes the sum of completion times least, and none waits for
//     work submitted later longer than its own run time; then the earlier
//     submission. The hardware bench waits for every other finite
//     execution, and persistent executions (Persistent@v1, persistent.go)
//     come after all finite ones, in submission order: they take what is
//     free now, what is held for finite work expected to start later too
//     (that work kills them for room when it starts; overlayHolding), but
//     never what the pass placed. A wait that misses a start_by or
//     finish_by says so; neither makes anything stop.
//   - not_before: an execution is not admitted, and holds nothing, before
//     its not_before; from notBeforeHold before it, it holds what it needs
//     where it is going from its not_before, as backfill holds are (work
//     expected to end by then may use it meanwhile).
//   - placement: an execution goes to the node it fits on best, the one left
//     with the fewest free GPUs (CPU work stays off GPU nodes, GPU work packs),
//     then the most free CPU. It is reserved when that node's executor polls.
//   - backfill: an execution that fits nowhere holds what it can use on its
//     closest node, and only when what stops it is other leases (they end),
//     from when it is expected to start there (estimate.go: when enough of
//     those leases are expected to have ended; now when no estimate tells).
//     Later executions run on whatever nobody holds, and on what it holds
//     if they are expected to end by then. An execution blocked by
//     something that does not end by itself (a foreign GPU process, a stale
//     observation, a node too small) holds nothing.
//   - room: running finite work is never stopped for waiting work. A finite
//     execution that fits nowhere has persistent executions killed, and the
//     hardware bench suspended, when their GPUs, RAM or host ports are what
//     stops it, the fewest needed (room.go). CPU is never a reason to stop
//     anything: too little of it slows work down, it breaks nothing.
//   - accounting: a lease's capacity is counted once. CPU is total minus
//     what each lease is counted for (cpuCounted): its cpu_millis_min when
//     it declared one (it lends the rest of its reservation, running
//     slower instead of being stopped), else what its attempt took at most
//     over the last window its executor sampled, with headroom, up to its
//     reservation (all of it until a whole window was sampled); a
//     persistent lease's CPU is finite work's, and persistent work borrows
//     nothing of finite leases'. Incus containers share a node's CPU by
//     weight in proportion to their reservations; RAM is what is
//     observed free minus the part of each reservation its attempt does not
//     use yet (attempt_usage), a reservation counted only up to what runs
//     like it were seen to take (estimate.go), when enough of them were;
//     disk is what is observed free minus every reservation, since bytes
//     written overstate what stays on disk.
//   - a node with a filesystem under the free-space watermark admits nothing.
//
// Every waiting execution's reason is kept in admission_waits.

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

	"kairo/internal/instant"
	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

// notBeforeHold is how long before its not_before an execution starts to hold
// what it needs (planner.notYet).
const notBeforeHold = 2 * time.Hour

// SchedulingPolicy holds the installation-wide admission settings.
type SchedulingPolicy struct {
	// DiskMinFreeBytes is the free space every registered filesystem keeps,
	// capped at 5% of its size: a node with a filesystem under it admits
	// nothing, and no admission may take a filesystem under it. 0 disables it.
	DiskMinFreeBytes int64
	// GangSegmentPrefix is where the segments of gangs' generations take
	// their subnets (the daemon's [fabric] segment_prefix): without it no
	// gang is placed (its members meet on a segment of the fabric).
	GangSegmentPrefix string
}

// DefaultDiskMinFreeBytes is the default filesystem watermark (5 GiB).
const DefaultDiskMinFreeBytes = 5 << 30

// SetSchedulingPolicy replaces the admission settings.
func (s *Store) SetSchedulingPolicy(p SchedulingPolicy) { s.policy = p }

// SchedulingPolicy is the admission settings in force.
func (s *Store) SchedulingPolicy() SchedulingPolicy { return s.policy }

const (
	// executorLiveWindow: an executor not seen for this long gets no
	// placements (one never seen yet is assumed live).
	executorLiveWindow = time.Minute
	// usageFreshness: an older usage sample counts as no sample.
	usageFreshness = 2 * time.Minute
)

// liveLeaseStates are the lease states that hold their resources.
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
	lease                  string // the live lease on any row of the device
	external, unattributed bool
	owner                  bool   // its owner uses it (owneruse.go)
	evidence               string // a foreign process on it, for messages
}

type capKey struct{ node, kind, filesystem string }

type planCapacity struct {
	resourceID  string
	total, free sql.NullInt64
	// floor is what the node's owner keeps free of its RAM (its provider's
	// evidence floor_bytes, owneruse.go): not counted as free, so that what
	// is placed does not take the node under it and is not suspended at
	// once for its owner
	floor int64
	// growth: of a disk, the room what runs on it writes into (data/growth.go):
	// a disk reservation is admitted only above it
	growth int64
}

type planLease struct {
	id, executionID, attemptID, executorID, nodeID, projectID, label string
	epoch                                                            int64
	gang                                                             bool
	startedAt                                                        time.Time
	// persistent: its execution is a persistent task's (killed for room);
	// bench: the hardware bench's (suspended for room)
	persistent, bench bool
	// victim: a running attempt that may be stopped for room (persistent:
	// killed; the bench: suspended); suspending: it already has a live
	// suspend command; terminating: a kill for room is asked of it.
	victim, suspending, terminating, allowsUnattributed bool
	preemptionCommand                                   string
	devices                                             []string
	capacity                                            map[capKey]int64
	used                                                map[capKey]int64 // taken up, of capacity
	cpuMin                                              int64            // its cpu_millis_min (-1: none declared)
	ramExpected                                         int64            // RAM runs like it took at most, with headroom (0: not known)
	// For its run-time estimate (estimate.go): the execution's queue, Task
	// and argv, and when its attempt started and whether it has exited.
	queueID, taskID *string
	argvJSON        string
	attemptStarted  string
	attemptExited   bool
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
	// persistent: a persistent execution's demand, which borrows only the
	// lendable CPU of persistent leases (a finite one borrows the lendable
	// CPU of finite leases and the CPU of persistent ones)
	persistent          bool
	gpus                []gpuDemand
	capacity            []capDemand
	ports               []int // host ports its container publishes (ports.go)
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
	// bench: the hardware bench's execution (it waits for every other
	// finite one)
	bench  bool
	label  string
	demand planDemand
	gangID string
	ranks  []planRank
	// links: what the gang says its members' links must be (nil: any)
	links     *gangLinks
	submitted time.Time
	// inputsWait: why it is not admitted yet for its inputs (data/inputs.go);
	// empty when it has none, or each is where it is planned.
	inputsWait string
	// storeWait: why it is not admitted yet for the store it names (its
	// store is being moved: data/stores_moved.go).
	storeWait string
	// endsIn is how long it is expected to run once admitted (0: no
	// estimate, it may use nothing held for others).
	endsIn time.Duration
	// output: where its run's output directory is, and its landing
	// (outputhome.go); nil when it has neither.
	output *candidateOutput

	nodeFromInputs bool
	inputCosts     []data.InputCost
	replannedAt    time.Time

	pending      bool
	pendingOn    []string
	pendingNodes []string
	pendingAfter string
}

type planModel struct {
	stamp     time.Time
	policy    SchedulingPolicy
	executors []planExecutor
	gpus      map[string][]planGPU // by node, ordered by id
	devices   map[string]*planDevice
	capacity  map[capKey]planCapacity
	leases    map[string]*planLease
	leaseIDs  []string
	lowDisk   map[string][]string // node -> messages
	// storeMoving: node -> why nothing is placed there (every volatile store
	// of it being moved)
	storeMoving map[string]string
	workStores  map[string][]planStore
	caches      map[string]map[string]int64
	// portHolders: portKey -> the live lease whose execution publishes it
	portHolders map[string]string
	labels      map[string]string // scope id -> name
	// benchQueue: the scope id of the hardware bench's queue (none: "")
	benchQueue string
	// leaseEnds is when each live lease is expected to give back what it
	// holds (estimate.go); a lease without one is not expected to.
	leaseEnds map[string]time.Time
	// perf is what benches measured of nodes and the paths between them,
	// and landable the nodes with a volatile store a live executor serves:
	// where a run's output directory can be brought (outputhome.go).
	perf     *nodePerf
	landable map[string]bool
	// owners are the nodes whose CPU or RAM their owner uses: the kinds
	// (owneruse.go)
	owners map[string][]string
	// routing: the nodes that route on the fabric (run FRR); reach: the
	// pairs of them that reach each other now (each reported a handshake
	// with the other within handshakeFresh: fabricPair)
	routing map[string]bool
	reach   map[[2]string]bool
	// links: what was measured of each directed link between them;
	// metered: the nodes whose uplink is (fabric_evidence.go)
	links   map[[2]string]linkEvidence
	metered map[string]bool

	rootPools map[string]rootPool

	roomMade map[string]time.Time
	waiters  map[string]string
}

const (
	roomGrace = 2 * time.Minute
	roomFor   = "room for "
)

type rootPool struct {
	filesystem string
	reserve    int64
}

const (
	rootPoolAttribute    = "root_pool"
	rootReserveAttribute = "root_reserve_bytes"
)

// planOverlay is what the pass has handed out so far: devices placed on or
// held for an execution, and capacity placed or held per node. The pass
// keeps placements (and room made by preemption) in one, and the holds of
// waiting executions apart (planner.holds, overlayFor).
type planOverlay struct {
	devices  map[string]string
	capacity map[capKey]int64
	ports    map[string]string // portKey -> execution placed now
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

// planFit is one execution's fit on one node: what it gets (all of it when
// ok, what is free of it otherwise) or why not.
type planFit struct {
	ok       bool
	node     string
	gpus     []string // resource ids
	devices  []string
	capacity []planCapacityChoice
	ports    []string // portKey
	reason   string
	message  string
	terminal bool
	store    string
}

func (f *planFit) fail(reason, message string, terminal bool) {
	f.ok = false
	if f.reason == "" {
		f.reason, f.message, f.terminal = reason, message, terminal
		return
	}
	f.message += "; " + strings.TrimPrefix(message, f.node+": ")
}

// assignedRank holds, in an overlay, what assign gave a rank of the placement
// it is building.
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
	if err := m.findMovingStores(ctx, tx); err != nil {
		return nil, err
	}
	if err := m.loadWorkStores(ctx, tx); err != nil {
		return nil, err
	}
	return m, nil
}

// findMovingStores notes each node whose volatile stores are all being moved
// (data/stores_moved.go): an attempt there gets no scratch nor output directory
// until a move is done, so nothing is placed there meanwhile (store_moving).
// pve1's CI checks failed at launch while its one store moved (2026-11-29).
func (m *planModel) findMovingStores(ctx context.Context, tx *sql.Tx) error {
	declared, err := data.DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	usable := map[string]bool{}
	moving := map[string][]string{}
	for _, d := range declared {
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

// loadLabels adds the names of scopes not named yet: only those of leases and
// candidates are read, not every scope there is (a pass runs several times a
// second per executor, and scopes only grow).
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
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	rows.Close()
	// the nodes that route on the fabric: a gang's members go there only,
	// and only to ones that reach each other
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
		m.reach[pair] = n == 2 // both ways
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
		ri.kind<>'gpu' OR `+declaredGPUFilter+`,CASE WHEN ri.kind='ram' THEN o.evidence_json END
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
				FloorBytes int64 `json:"floor_bytes"`
			}
			if json.Unmarshal([]byte(evidence.String), &e) == nil && e.FloorBytes > 0 {
				row.floor = e.FloorBytes
			}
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
		// its owner's use of the node's CPU or RAM keeps work off the node
		// (owneruse.go)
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
		u.ram_bytes,u.disk_written_bytes,u.cpu_millis,u.observed_at,
		COALESCE((SELECT (rr.constraints_json::jsonb->>'min_quantity')::bigint FROM resource_requests rr WHERE rr.execution_id=e.id AND rr.request_type='capacity' AND rr.kind='cpu' AND rr.constraints_json::jsonb->>'min_quantity' IS NOT NULL),-1),
		e.queue_scope_id,e.task_scope_id,e.argv_json,COALESCE(a.started_at,''),a.exited_at IS NOT NULL,e.ports_json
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
			&u.ram, &u.disk, &u.cpu, &u.at, &l.cpuMin, &l.queueID, &l.taskID, &l.argvJSON, &l.attemptStarted, &l.attemptExited, &portsRaw); err != nil {
			rows.Close()
			return err
		}
		// the host ports its execution publishes are the node's while it lives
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
		// A victim's GPUs must be safe to hand over once it suspends: on its
		// executor's node, observed, and without foreign activity.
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
		// Bytes written are not taken as disk used: a rewritten checkpoint
		// or a deleted temporary file counts in them, so they could only
		// shrink a reservation too far.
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
	// a persistent attempt asked to be killed for room (persistent.go)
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
	// An attempt that rejected a suspend is not suspended again for room
	// (that rejection is its answer, and asking again would loop): it is no
	// victim, so the planner looks for room elsewhere instead of choosing it
	// every pass.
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

// onNode is the executor a slot runs on: the caller when it is on the slot's
// node and matches the selector (executors of one node share its resources),
// else the one the pass chose.
func (m *planModel) onNode(slot planSlot, caller planExecutor, selector string) planExecutor {
	if caller.id != "" && caller.nodeID == slot.executor.nodeID && selectors.Matches(selector, caller.nodeID, caller.attributes) {
		return caller
	}
	return slot.executor
}

// deviceObserved reports whether the device has a fresh row on node.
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

// watermark is the free space a filesystem keeps.
func (m *planModel) watermark(c planCapacity) int64 {
	if m.policy.DiskMinFreeBytes <= 0 || !c.total.Valid {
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

// available is what capacity key offers to an execution (persistent: a
// persistent one's) before this pass hands any out, with the leases freed()
// names counted as gone.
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
			// A suspended attempt gives back the RAM it uses; what it wrote
			// stays on disk.
			if key.kind == "ram" && measured {
				reclaimed += used
			}
			continue
		}
		if key.kind == "cpu" {
			reserved += l.cpuCounted(quantity, used, measured, persistent)
			continue
		}
		// A RAM reservation counts up to what runs like it were seen to
		// take (with headroom), never less than its attempt uses now; one
		// whose use is not known now counts in full, and so does one holding
		// a GPU: the host memory CUDA pins is not in the samples (RSS, PSS,
		// working set), and a host without swap hangs when it runs out.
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
		// what is free now, less its owner's floor, holds what reservations
		// have still to take and what is placed now
		return min(c.total.Int64-reserved, min(c.total.Int64, c.free.Int64+reclaimed)-outstanding-c.floor), true
	default:
		return c.free.Int64 - outstanding, c.free.Valid
	}
}

// cpuHeadroom is added to the CPU a lease was measured to take, after a
// quarter again, for what it is counted for (cpuCounted).
const cpuHeadroom = 250

// cpuCounted is the CPU (millicores) a lease reserving quantity is counted
// for against a demand (persistent: a persistent execution's):
//   - by a finite demand, a persistent lease: none (all of its CPU is
//     finite work's);
//   - by a persistent demand, a finite lease: all of it (persistent work
//     borrows nothing of finite work's);
//   - a lease that declared cpu_millis_min: that, whatever it takes (it
//     lends the rest; the hardware bench keeps all it reserved so);
//   - any other: what its attempt took at most over its executor's last
//     window (measured: used), plus a quarter and cpuHeadroom, up to its
//     reservation; all of it while that is not known (a run that has not
//     run a whole window may not have shown yet what it takes).
//
// Work that takes more than it is counted for shares the node's CPU with
// the rest by weight, in proportion to what each reserved (the cpu.weight
// of Incus containers), and slows down: CPU stops nothing.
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
	}
	return quantity
}

func noneFreed(string) bool { return false }
func allFreed(string) bool  { return true }

// fit places demand on node against what ov has handed out.
func (m *planModel) fit(node string, demand planDemand, ov planOverlay, freed func(string) bool) planFit {
	f := planFit{ok: true, node: node}
	if low := m.lowDisk[node]; len(low) != 0 {
		f.fail("disk_low_watermark", node+": "+strings.Join(low, "; "), false)
		return f
	}
	if moving := m.storeMoving[node]; moving != "" {
		f.fail("store_moving", moving, false)
		return f
	}
	// a host port is the node's: one execution publishes it at a time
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
			// A suspending victim's memory is given back with the device.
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
		available -= ov.capacity[key]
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
			floor = max(c.minFreeAfter, m.watermark(row)) + row.growth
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

// freeGPUs counts node's GPUs nobody has or holds, apart from taken.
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

// better reports whether fit a leaves its node in a better state than b.
func (m *planModel) better(a, b planFit, ov planOverlay) bool {
	if fa, fb := m.freeGPUs(a.node, ov, a.devices), m.freeGPUs(b.node, ov, b.devices); fa != fb {
		return fa < fb
	}
	if ca, cb := m.cpuLeft(a, ov), m.cpuLeft(b, ov); ca != cb {
		return ca > cb
	}
	return a.node < b.node
}

// cpuLeft is the fraction of its node's CPU left after fit.
func (m *planModel) cpuLeft(f planFit, ov planOverlay) float64 {
	key := capKey{f.node, "cpu", ""}
	row, ok := m.capacity[key]
	if !ok || !row.total.Valid || row.total.Int64 <= 0 {
		return 0
	}
	available, _ := m.available(key, row, noneFreed, true)
	available -= ov.capacity[key]
	for _, c := range f.capacity {
		if c.key == key {
			available -= c.quantity
		}
	}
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

// planPlacement is the pass's decision for one candidate: slots to reserve
// (every rank of a gang), a terminal reason, or a wait.
type planPlacement struct {
	slots    []planSlot
	terminal string
	wait     planWait
	victims  []*planLease
	// move: its run's output directory is to be moved first (outputhome.go)
	move   *planMove
	replan *inputsReplan
}

type planner struct {
	m  *planModel
	ov planOverlay
	// room: the pass may stop persistent executions and the hardware bench
	// to make room for finite ones (room.go)
	room bool
	// victims are leases already chosen to make room in this pass.
	victims map[string]bool
	// holds are what waiting executions hold (place), apart from ov.
	holds []planHold
	// anyReach: assign places a gang's members whether or not their nodes
	// reach each other (to tell a partition from want of room)
	anyReach bool
	// want: what the gang being placed says its members' links must be;
	// missing: the links assign found no measurement of; measure: the links
	// to ask a sample of (fabric_evidence.go)
	want    *gangLinks
	missing map[[2]string]bool
	measure map[[2]string]bool

	claimed map[string]time.Time
}

// reachesAll reports whether node reaches every node of others on the
// fabric now (a gang's members go only to nodes that all do: issue #47,
// partitions). One node alone reaches all.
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

// fabricPair is the key of the pair a, b in planModel.reach.
func fabricPair(a, b string) [2]string {
	if b < a {
		a, b = b, a
	}
	return [2]string{a, b}
}

func newPlanner(m *planModel, room bool) *planner {
	return &planner{m: m, ov: newOverlay(), room: room, victims: map[string]bool{}, measure: map[[2]string]bool{}, claimed: map[string]time.Time{}}
}

// unknownRunTime is the run time a finite execution is taken to have, for
// its order (due), when no run like it ended yet.
const unknownRunTime = time.Hour

// class orders kinds of candidates: finite executions, then the hardware
// bench, then persistent executions.
func (c *planCandidate) class() int {
	switch {
	case c.execution.Persistent:
		return 2
	case c.bench:
		return 1
	}
	return 0
}

// due is when a finite candidate would end had it started when it was
// submitted: its submission plus its estimated run time left
// (unknownRunTime when none). The earliest goes first: of candidates
// submitted together the shortest (the order that makes the sum of their
// completion times least); and as every later submission is due after it
// was submitted, none waits for later ones longer than its own run time.
func (c *planCandidate) due() time.Time {
	run := c.endsIn
	if run <= 0 {
		run = unknownRunTime
	}
	return c.submitted.Add(run)
}

// order yields the finite candidates first: those with a start_by or
// finish_by, the latest they may start to keep it first, then the earliest
// due, then submission; then the hardware bench, then persistent
// candidates, by submission.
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

// slotsFor lists, per node, the executor a demand would run on there (a
// gang member's: only on a node that routes on the fabric, where its
// generation's segment can be).
func (p *planner) slotsFor(selector string, gang bool) []planExecutor {
	var slots []planExecutor
	seen := map[string]bool{}
	for _, e := range p.m.executors {
		if seen[e.nodeID] || !selectors.Matches(selector, e.nodeID, e.attributes) {
			continue
		}
		if gang && !p.m.routing[e.nodeID] {
			continue
		}
		seen[e.nodeID] = true
		slots = append(slots, e)
	}
	return slots
}

// place decides one candidate and records the decision in the overlay; a
// wait says when it misses the candidate's start_by or finish_by.
func (p *planner) place(c *planCandidate) planPlacement {
	placement, start := p.decide(c)
	if len(placement.slots) == 0 && placement.terminal == "" {
		placement.wait.message += p.deadlineNote(c, start)
		if c.nodeFromInputs && placement.replan == nil {
			placement.wait.message += p.pinNote(c)
		}
	}
	return placement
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

// decide is place without the deadline note; start is when the candidate is
// expected to start when it waits (zero: not known).
func (p *planner) decide(c *planCandidate) (planPlacement, time.Time) {
	// a gang's members' links must be what it says (fabric_evidence.go)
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
	// Where its run's output directory is (outputhome.go): it waits for it,
	// has it moved, or goes where it is.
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
	// What the pass has handed out, as c sees it: what is held for an
	// execution expected to start only after c would end does not stop it.
	ov := p.overlayFor(c)
	if slots, ok := p.assign(ranks, options, ov, noneFreed); ok {
		p.commit(c, slots)
		return planPlacement{slots: slots}, time.Time{}
	}
	// Nowhere to go now. A single execution whose every node refuses it by
	// its own policy ends here.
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
	// Where it would go once the leases in its way end, if anywhere.
	p.missing = map[[2]string]bool{}
	target, transient := p.assign(ranks, options, newOverlay(), allFreed)
	if !transient && len(ranks) > 1 && p.want != nil {
		// would it fit on nodes that reach each other but for what it says
		// its links must be: the measurements are missing, or short of it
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
		// members that would fit but on nodes that do not all reach each
		// other on the fabric now (a partition): it waits, placed across none
		p.anyReach = true
		_, fits := p.assign(ranks, options, newOverlay(), allFreed)
		p.anyReach = false
		if fits {
			return planPlacement{wait: planWait{reason: "fabric_partitioned", message: "the nodes that could hold its members do not all reach each other on the fabric now (no fresh handshake both ways)"}}, time.Time{}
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
		return planPlacement{wait: planWait{reason: f.reason, node: f.node, message: rankPrefix(c, ranks[0]) + message}}, time.Time{}
	}
	// Nothing is stopped for room that only an execution waiting for its
	// not_before holds: it is free until then, and stopping work now would
	// leave it idle (the execution waits, holding as below, instead).
	// Nor for room it would not make: what would still be short is then the
	// reason it waits. Only a finite execution has room made (room.go).
	var stuck planWait
	if !p.onlyNotBeforeInTheWay(c, ranks, options) {
		stuck = p.stillShort(c, ranks, target, ov)
	}
	if p.room && stuck.reason == "" && !p.onlyNotBeforeInTheWay(c, ranks, options) {
		if victims, slots, ok := p.makeRoom(c, ranks, target, ov); ok {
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
	// Hold what it can use where it is going, from when it is expected to
	// start there: work expected to end by then may use it meanwhile.
	all := p.overlayFor(nil)
	start, gone, known := p.startFreeing(ranks, target, all)
	if !known {
		start = p.m.stamp
	}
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
	// What it may stop would not make room: the reason is what would still
	// be short (RAM, say, where a GPU it could have is leased).
	if stuck.reason != "" {
		message := stuck.message + ", so none is stopped for it"
		if wait.reason != stuck.reason && wait.message != "" {
			message += "; and " + wait.message
		}
		wait = planWait{reason: stuck.reason, node: stuck.node, message: message}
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

// notYet decides a candidate before its not_before: nothing is placed and
// nothing suspended for it. Within notBeforeHold of it, what it needs is held
// where it is going (as for a blocked execution, place) from its not_before,
// or from when what runs there is expected to end if that is later: only
// work expected to end by then may use it meanwhile.
func (p *planner) notYet(c *planCandidate, ranks []planRank, options [][]planExecutor, notBefore time.Time) (planPlacement, time.Time) {
	zone := notBefore.Location()
	wait := planWait{reason: "not_before", message: "not admitted before its not_before " + formatInstant(notBefore, zone)}
	if notBefore.Sub(p.m.stamp) > notBeforeHold {
		wait.message += "; nothing is held for it before " + formatInstant(notBefore.Add(-notBeforeHold), zone)
		return planPlacement{wait: wait}, notBefore
	}
	// Where it fits by its not_before: beside what the pass has handed out,
	// once the leases expected to end by then have; else where it would go
	// once every lease in its way ends.
	all := p.overlayFor(nil)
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
	start, known := p.startAt(ranks, target, all)
	if !known || start.Before(notBefore) {
		start = notBefore
	}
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

// staleDeadline: a start_by or finish_by further past than this (a rerun
// days later of a task that declared one) neither orders nor is reported.
const staleDeadline = 12 * time.Hour

// deadline is a start_by or finish_by of c, unless it is stale.
func (c *planCandidate) deadline(stamp time.Time, value *string) (time.Time, bool) {
	t, ok := instant.Parse(deref(value))
	if !ok || stamp.Sub(t) > staleDeadline {
		return time.Time{}, false
	}
	return t, true
}

// mustStartBy is the latest c may start to keep its start_by and its
// finish_by (less its estimated run time, when there is one); ok is false
// when it has neither (or only stale ones).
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

// deadlineNote is what a wait of c says of its start_by and finish_by: that
// one has passed, or that it is expected to be missed (start: when c is
// expected to start, zero when not known).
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

// formatInstant is a time as a wait shows it, in zone (the one it was
// declared with).
func formatInstant(t time.Time, zone *time.Location) string {
	return t.In(zone).Format("2006-01-02 15:04 -07:00")
}

// deref is *s, or "" for nil.
func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// planHold is what a waiting execution holds where it is going.
type planHold struct {
	// from is when it is expected to start there (the pass's stamp when no
	// estimate says): an execution expected to end by then may use the hold.
	from time.Time
	fit  planFit
	by   string
	// notBefore: held for an execution waiting for its not_before (notYet).
	notBefore bool
}

// overlayFor is what the pass has handed out as c sees it: every placement,
// and every hold unless c is expected to end by the time the hold starts
// (c nil, or without an estimate: every hold).
func (p *planner) overlayFor(c *planCandidate) planOverlay {
	return p.overlayHolding(c, func(planHold) bool { return true })
}

// overlayHolding is overlayFor(c) with only the holds keep accepts. A
// persistent execution sees none: it may start on what is held for finite
// work expected to start later, which, when it does, has it killed for the
// GPUs, RAM and ports it needs (room.go) and counts none of its CPU
// (cpuCounted). It still never takes what this pass placed.
func (p *planner) overlayHolding(c *planCandidate, keep func(planHold) bool) planOverlay {
	if len(p.holds) == 0 || c != nil && c.execution.Persistent {
		return p.ov
	}
	var end time.Time
	if c != nil && c.endsIn > 0 {
		end = p.m.stamp.Add(c.endsIn)
	}
	ov := p.ov.clone()
	for _, h := range p.holds {
		if keep(h) && (end.IsZero() || end.After(h.from)) {
			ov.take(h.fit, h.by)
		}
	}
	return ov
}

// onlyNotBeforeInTheWay reports whether c would fit now but for what is held
// for executions waiting for their not_before.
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

// startAt is when ranks could start on target if what runs there ends as
// estimated: per rank, when enough of the leases in its way will have ended
// for it to fit beside what ov hands out, and the latest of those. known is
// false when the estimates cannot tell (a lease in the way has none, or all
// the leases with one ending is not enough).
func (p *planner) startAt(ranks []planRank, target []planSlot, ov planOverlay) (time.Time, bool) {
	start, _, known := p.startFreeing(ranks, target, ov)
	return start, known
}

func (p *planner) startFreeing(ranks []planRank, target []planSlot, ov planOverlay) (time.Time, []map[string]bool, bool) {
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
		sort.SliceStable(inTheWay, func(a, b int) bool {
			ea, ka := p.givesBack(inTheWay[a])
			eb, kb := p.givesBack(inTheWay[b])
			if ka != kb {
				return ka
			}
			return ea.Before(eb)
		})
		gone := map[string]bool{}
		freed := func(id string) bool { return gone[id] }
		at, fits := p.m.stamp, p.m.fit(slot.fit.node, ranks[i].demand, ov, freed).ok
		for _, id := range inTheWay {
			if fits {
				break
			}
			end, known := p.givesBack(id)
			if !known {
				break
			}
			gone[id] = true
			at = end
			fits = p.m.fit(slot.fit.node, ranks[i].demand, ov, freed).ok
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
	if at, claimed := p.claimed[id]; claimed {
		return at, !at.IsZero()
	}
	end, known := p.m.leaseEnds[id]
	return end, known
}

func (p *planner) claim(c *planCandidate, start time.Time, gone map[string]bool) {
	run := c.endsIn
	if run <= 0 {
		run = unknownRunTime
	}
	end := start.Add(run)
	for id := range gone {
		p.claimed[id] = end
	}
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

// formatAbout is a rough duration: minutes under an hour, else hours and
// minutes.
func formatAbout(d time.Duration) string { return dbtx.FormatAbout(d) }

func rankPrefix(c *planCandidate, r planRank) string {
	if c.gangID == "" {
		return ""
	}
	return fmt.Sprintf("rank %d: ", r.rank)
}

// assignBudget bounds the nodes assign tries for one placement.
const assignBudget = 20000

// assign puts every rank on a distinct node (all or nothing), each on the
// best node left for it, trying the most constrained rank first.
func (p *planner) assign(ranks []planRank, options [][]planExecutor, ov planOverlay, freed func(string) bool) ([]planSlot, bool) {
	order := make([]int, len(ranks))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return len(options[order[a]]) < len(options[order[b]]) })
	slots := make([]planSlot, len(ranks))
	// every rank on a node of its own: not when the nodes are fewer
	nodes := map[string]bool{}
	for _, opts := range options {
		for _, e := range opts {
			nodes[e.nodeID] = true
		}
	}
	if len(nodes) < len(ranks) {
		return slots, false
	}
	// the search is bounded (it runs under the decision lock): a gang it
	// gives up on waits, as one that does not fit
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
			// Taken for a rank of this placement: the other ranks must see
			// its devices as held (a GPU shared by two nodes is one device,
			// and an empty holder would not count as one).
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

// makeRoom finds the fewest leases of persistent executions (killed) and of
// the hardware bench (suspended) whose end lets every rank of the finite c
// fit on its target node.
func (p *planner) makeRoom(c *planCandidate, ranks []planRank, target []planSlot, ov planOverlay) ([]*planLease, []planSlot, bool) {
	pool := p.victimPool(c, target)
	sort.SliceStable(pool, func(a, b int) bool {
		x, y := pool[a], pool[b]
		if gx, gy := x.suspending || x.terminating, y.suspending || y.terminating; gx != gy {
			return gx // already going: costs nothing
		}
		if x.bench != y.bench {
			return x.bench // goes on from where it was, unlike a killed one
		}
		if x.gang != y.gang {
			return !x.gang // a gang victim stops every rank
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
	// Drop any pick the others make unnecessary.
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

// victimPool lists the leases the finite c may stop to go to target: of a
// persistent execution or the hardware bench (not for the bench itself),
// running (or already going), holding something there, and not chosen for
// another execution of this pass. A persistent c stops nothing.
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
		pool = append(pool, l)
	}
	return pool
}

// stillShort says, for c that may stop leases to go to target, what would
// still be short there were all of them stopped (a GPU it could have coming
// free, but not the RAM others hold, say): stopping them would not make
// room, and so none is. It is empty when that would make room, or c may stop
// nothing (what is in its way is then the reason).
func (p *planner) stillShort(c *planCandidate, ranks []planRank, target []planSlot, ov planOverlay) planWait {
	pool := p.victimPool(c, target)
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

// reaches reports whether lease l holds anything on one of nodes.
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

// loadPlanCandidates returns every waiting execution that may be admitted
// now (its scope chain open, no live lease; a gang by its leader).
//
// It costs a fixed number of queries whatever the number of candidates (one
// round trip each, which matters with the database across a network): the
// candidates with their gangs, the members of those gangs, and the resource
// requests of all of them.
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
	// what each gang says its members' links must be (fabric_evidence.go)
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

// loadDemandsTx returns the demand of each execution (demandOf), in one
// query.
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

// demandOf groups an execution's resource requests (in loadResourceRequestsTx
// order): exclusive requests one by one, capacity requests summed per kind
// and filesystem.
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

// waitRefresh: a wait whose reason and node stay the same is rewritten (for
// numbers in its message) at most this often.
const waitRefresh = 30 * time.Second

// saveWaitsTx records the pass's wait reasons: a row is rewritten when its
// reason changes (its message at most every waitRefresh) and, after a
// complete pass, dropped for executions that no longer wait.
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

// saveNodeAlertsTx keeps node_alerts in step with the low filesystems the
// pass found, with an event when one starts or ends.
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

// AttemptUsage is what an attempt's process tree uses; a nil field is not
// known.
type AttemptUsage struct {
	// RAMBytes is the RAM it uses now; DiskWrittenBytes the most bytes it
	// was seen to have written.
	RAMBytes, DiskWrittenBytes *int64
	// CPUMillis is the most CPU it took lately, in millicores: the most of
	// the means between its executor's samples over the last window
	// (executor/usage.go), known only once they cover a whole window.
	CPUMillis *int64
}

// RecordAttemptUsage stores what an attempt's process tree uses now.
func (s *Store) RecordAttemptUsage(ctx context.Context, attemptID string, u AttemptUsage) error {
	result, err := s.exec(ctx, `INSERT INTO attempt_usage(attempt_id,ram_bytes,disk_written_bytes,cpu_millis,observed_at) SELECT id,$1,$2,$3,$4 FROM attempts WHERE id=$5
		ON CONFLICT(attempt_id) DO UPDATE SET ram_bytes=excluded.ram_bytes,disk_written_bytes=excluded.disk_written_bytes,cpu_millis=excluded.cpu_millis,observed_at=excluded.observed_at`,
		u.RAMBytes, u.DiskWrittenBytes, u.CPUMillis, now(), attemptID)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// AdmissionWait is why a waiting execution has not been admitted yet.
type AdmissionWait struct {
	ExecutionID string  `json:"execution_id"`
	Reason      string  `json:"reason"`
	NodeID      *string `json:"node_id,omitempty"`
	Message     string  `json:"message"`
	Since       string  `json:"since"`
}

// AdmissionWaits returns the recorded wait of each of executionIDs that has
// one.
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
