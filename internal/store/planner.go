package store

import (
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"kairo/internal/instant"
	"kairo/internal/orchestration"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

const notBeforeHold = 2 * time.Hour

type SchedulingPolicy struct {
	DiskMinFreeBytes        int64
	GangSegmentPrefix       string
	RAMSettle               time.Duration
	GPUMinComputeCapability string
}

func (p SchedulingPolicy) gpuNeeds(minCC string) string {
	if minCC != "" {
		return minCC
	}
	return p.GPUMinComputeCapability
}

func (p SchedulingPolicy) gpuTooOld(have, minCC string) bool {
	return orchestration.ComputeCapabilityBelow(have, p.gpuNeeds(minCC))
}

const (
	DefaultDiskMinFreeBytes = 5 << 30
	DefaultRAMSettle        = 10 * time.Minute
)

func (s *Store) SetSchedulingPolicy(p SchedulingPolicy) { s.policy = p }

func (s *Store) SchedulingPolicy() SchedulingPolicy { return s.policy }

const (
	executorLiveWindow = time.Minute
	usageFreshness     = 2 * time.Minute
	unheardReplanAfter = 10 * time.Minute
)

const liveLeaseStates = dbtx.LiveLeaseStates

type planExecutor struct {
	id, nodeID, attributes, nodeAttributes string
}

type planGPU struct {
	id, nodeID, device, cc string
	fresh                  bool
	total, free            sql.NullInt64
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
	persistent, persistentStrong, bench                              bool
	victim, suspending, terminating, allowsUnattributed              bool
	preemptionCommand                                                string
	devices                                                          []string
	capacity                                                         map[capKey]int64
	used                                                             map[capKey]int64
	ramHistory, ramUsed, ramPeak                                     int64
	ramMeasured, ramUnknown                                          bool
	queueID, taskID                                                  *string
	argvJSON                                                         string
	attemptStarted                                                   string
	attemptExited                                                    bool
	storeID                                                          string
	stored                                                           sql.NullInt64
}

func (l *planLease) weakPersistent() bool {
	return l.persistent && !l.persistentStrong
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
	persistentStrong    bool
	gpus                []gpuDemand
	capacity            []capDemand
	ports               []int
	chooseStore         bool
	project             string
	homeNode, homeStore string
	container           bool
	streams             []orchestration.StreamDecl
	ramNeed, ramOOM     int64
	ramUnknown          bool
}

func (d planDemand) weakPersistent() bool {
	return d.persistent && !d.persistentStrong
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
	secretWait string
	endsIn     time.Duration
	stayed     string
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
	secretKeyID string
	raws        *data.RawNeeds
	evictable   map[string]int64
	stamp       time.Time
	policy      SchedulingPolicy
	executors   []planExecutor
	goes        map[string]bool
	taskGoing   map[string]taskGoing
	unheard     []unheardExecutor
	gpus        map[string][]planGPU
	devices     map[string]*planDevice
	capacity    map[capKey]planCapacity
	stale       map[capKey]time.Duration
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

	roomMade  map[string]roomMade
	roomKills map[[2]string]roomKills
	roomFor   map[[2]string]roomHeld
	waiters   map[string]string

	speculating  map[string][]string
	unspeculated map[string]bool
	ramSettledBy time.Time
	ramTracked   map[string]bool
}

type roomMade struct {
	until  time.Time
	strong bool
}

type roomHeld struct {
	until   time.Time
	devices []string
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
	roomMadeMax       = 10 * time.Minute
	roomKillsWindow   = 6 * time.Hour
	roomKillsMaxPause = 2 * time.Hour
	roomPatience      = 10 * time.Minute
	roomWorthShare    = 4
	ramMeasureWait    = 2
	roomFor           = "room for "
)

const roomTakenSQL = `EXISTS(SELECT 1 FROM leases vl JOIN lease_items vi ON vi.lease_id=vl.id AND vi.kind='gpu' AND vi.resource_id IS NOT NULL
	JOIN lease_items oi ON oi.resource_id=vi.resource_id AND oi.kind='gpu' JOIN leases ol ON ol.id=oi.lease_id
	JOIN execution_requests oe ON oe.id=ol.execution_id JOIN execution_requests ve ON ve.id=vl.execution_id
	WHERE vl.attempt_id=y.attempt_id AND ol.id<>vl.id AND oe.id<>substring(y.reason FROM '^` + roomFor + `(\S+)')
	AND oe.task_scope_id IS DISTINCT FROM ve.task_scope_id AND ol.created_at::timestamptz>y.requested_at::timestamptz
	AND NOT EXISTS(SELECT 1 FROM leases wl WHERE wl.execution_id=substring(y.reason FROM '^` + roomFor + `(\S+)')
		AND wl.created_at::timestamptz>y.requested_at::timestamptz AND wl.created_at::timestamptz<=ol.created_at::timestamptz) OFFSET 0)`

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
	devices     map[string]string
	capacity    map[capKey]int64
	ports       map[string]string
	takers      map[capKey][]string
	speculating map[string]string
}

func newOverlay() planOverlay {
	return planOverlay{devices: map[string]string{}, capacity: map[capKey]int64{}, ports: map[string]string{}, takers: map[capKey][]string{}, speculating: map[string]string{}}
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
	for k, v := range o.speculating {
		c.speculating[k] = v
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

	ramUnknown bool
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

func (o planOverlay) place(f planFit, executionID string) {
	o.take(f, executionID)
	if f.ramUnknown {
		o.speculating[f.node] = executionID
	}
}

func (o planOverlay) give(f planFit, executionID string) {
	if o.speculating[f.node] == executionID {
		delete(o.speculating, f.node)
	}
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

	waited []waitedAhead

	measuring string
}

type waitedAhead struct {
	c      *planCandidate
	reason string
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

func (c *planCandidate) class(hasDeadline bool) int {
	switch {
	case c.execution.PersistentStrong:
		return 1
	case c.execution.Persistent:
		return 4
	case c.bench:
		return 3
	case hasDeadline:
		return 0
	default:
		return 2
	}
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
			la, hasA := latest[remaining[i]]
			lb, hasB := latest[remaining[best]]
			ca, cb := remaining[i].class(hasA), remaining[best].class(hasB)
			if ca != cb {
				if ca < cb {
					best = i
				}
				continue
			}
			if ca == 0 && !la.Equal(lb) {
				if la.Before(lb) {
					best = i
				}
				continue
			}
			if ca == 0 || ca == 2 {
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
	c.stayed = ""
	placement, start := p.decide(c)
	if len(placement.slots) == 0 && placement.terminal == "" && len(placement.victims) == 0 {
		p.waited = append(p.waited, waitedAhead{c: c, reason: placement.wait.reason})
		placement.wait.message += p.holdRoomMade(c)
	}
	if len(placement.slots) == 0 && placement.terminal == "" {
		placement.wait.message += p.deadlineNote(c, start)
		switch {
		case c.nodeFromInputs && placement.replan == nil:
			placement.wait.message += p.pinNote(c) + copiesNote(c)
		case c.stayed != "" && c.output != nil && c.output.home != nil:
			placement.wait.message += outputHomeNote(c.output.home.NodeID, c.stayed)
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

func outputHomeNote(node, stayed string) string {
	note := "; on " + node + ", where its run's output directory (its checkpoint) is"
	if stayed != "" {
		note += " (" + stayed + ")"
	}
	return note
}

func (p *planner) pinNote(c *planCandidate) string {
	if h := c.followsOutput(); h != nil && h.NodeID == selectors.Node(c.selectorJSON) {
		return outputHomeNote(h.NodeID, c.stayed)
	}
	note := "; on " + selectors.Node(c.selectorJSON) + " for its inputs: other nodes are weighed by when it would end there"
	if next := c.replannedAt.Add(replanSettle); next.After(p.m.stamp) {
		note += " again in about " + formatAbout(next.Sub(p.m.stamp))
	} else {
		note += " at every pass"
	}
	return note
}

type unheardExecutor struct {
	planExecutor
	at time.Time
}

func (m *planModel) lastHeard(selector string) (time.Time, bool) {
	var latest time.Time
	found := false
	for _, u := range m.unheard {
		if selectors.Matches(selector, u.nodeID, u.attributes) && (!found || u.at.After(latest)) {
			latest, found = u.at, true
		}
	}
	return latest, found
}

func (l *landingView) moving() bool {
	return l != nil && (l.state == data.LandingWaiting || l.state == data.LandingPacking || l.state == data.LandingBringing)
}

func (p *planner) fitYielding(node string, demand planDemand, ov planOverlay) (planFit, bool) {
	freed := map[string]bool{}
	for _, id := range p.m.leaseIDs {
		l := p.m.leases[id]
		if l == nil || !l.weakPersistent() || l.nodeID != node {
			continue
		}
		freed[id] = true
		if f := p.m.fit(node, demand, ov, func(x string) bool { return freed[x] }); f.ok {
			return f, true
		}
	}
	return planFit{}, false
}

func (p *planner) planElsewhere(c *planCandidate, ranks []planRank, options [][]planExecutor, none planPlacement) planPlacement {
	if placement, done := p.planOutput(c, ranks, p.outputOptions(c, options)); done {
		return placement
	}
	if placement, done := p.followOutput(c); done {
		return placement
	}
	if placement, done := p.planInputsNode(c, ranks); done {
		return placement
	}
	return none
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
		var passed string
		options[i], passed = p.offGoingNodes(c, p.slotsFor(r.candidate.selectorJSON, c.gangID != ""))
		if len(options[i]) == 0 {
			message := "no live executor matches the executor labels"
			if c.gangID != "" {
				message = "no live executor on a node that routes on the fabric (runs FRR) matches the executor labels"
			}
			message += passed
			none := planPlacement{wait: planWait{reason: "no_executor", message: rankPrefix(c, r) + message}}
			if c.gangID == "" && c.nodeFromInputs && !c.pending {
				node := selectors.Node(c.selectorJSON)
				if heard, ok := p.m.lastHeard(c.selectorJSON); ok && p.m.stamp.Sub(heard) < unheardReplanAfter {
					if c.output != nil && c.output.landing.moving() {
						if placement, done := p.planOutput(c, ranks, p.outputOptions(c, options)); done {
							return placement, time.Time{}
						}
					}
					none.wait.message += fmt.Sprintf("; %s was last heard from %s ago, and what is planned there for its inputs goes elsewhere once that is %s", node, formatAbout(p.m.stamp.Sub(heard)), formatAbout(unheardReplanAfter))
					return none, time.Time{}
				}
				return p.planElsewhere(c, ranks, options, none), time.Time{}
			}
			return none, time.Time{}
		}
	}
	if c.secretWait != "" {
		return planPlacement{wait: planWait{reason: "secret_unavailable", message: c.secretWait}}, time.Time{}
	}
	if c.pending {
		return p.holdForPending(c, ranks, options)
	}
	if c.execution.Persistent && !c.execution.PersistentStrong {
		if wait, kept := p.keepOffRoomMade(options); kept {
			return planPlacement{wait: wait}, time.Time{}
		}
	}
	if placement, done := p.planOutput(c, ranks, p.outputOptions(c, options)); done {
		return placement, time.Time{}
	}
	if placement, done := p.followOutput(c); done {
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
	target, transient := p.assign(ranks, options, newOverlay(), p.m.transientlyFreed)
	p.m.growthGone = false
	if !transient && len(ranks) > 1 && p.want != nil {
		missing, want := p.missing, p.want
		p.want = nil
		_, fits := p.assign(ranks, options, newOverlay(), p.m.transientlyFreed)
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
		_, fits := p.assign(ranks, options, newOverlay(), p.m.transientlyFreed)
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
			if tf := p.m.fit(options[0][0].nodeID, ranks[0].demand, newOverlay(), p.m.transientlyFreed); !tf.ok {
				f = tf
			} else {
				f = p.m.fit(options[0][0].nodeID, ranks[0].demand, newOverlay(), allFreed)
			}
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
	aheadNote := ""
	p.measuring = ""
	if p.room && !p.onlyNotBeforeInTheWay(c, ranks, options) {
		var victims []*planLease
		var slots []planSlot
		ok := false
		try := func(on []planSlot) {
			if victims, slots, ok = p.makeRoom(c, ranks, on, ov); ok {
				if who := p.aheadTakes(c, slots, victims); who != "" {
					ok = false
					if aheadNote == "" {
						aheadNote = fmt.Sprintf("; nothing on %s is stopped for it, as %s, ahead of it, would take the room", slots[0].fit.node, who)
					}
				}
			}
		}
		if stuck.reason == "" {
			try(target)
		}
		for i := 0; !ok && i < len(others); i++ {
			try(others[i])
		}
		if ok {
			for _, v := range victims {
				p.victims[v.id] = true
			}
			for _, s := range slots {
				p.ov.place(s.fit, c.execution.ID)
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
			held = p.heldPart(p.settledFit(f, ranks[i].demand, all, start), ranks[i].demand, all, gone[i])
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
	if p.measuring == "" && wait.reason == "ram_unknown" {
		p.measuring = p.measuringNote(ranks, target, ov)
	}
	wait.message += aheadNote + p.measuring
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
		f := p.m.fit(e.nodeID, ranks[0].demand, newOverlay(), p.m.transientlyFreed)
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
		case f.reason == "insufficient_gpu", f.reason == "insufficient_ram":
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

func (p *planner) holdRoomMade(c *planCandidate) string {
	var notes []string
	for _, key := range slices.SortedFunc(maps.Keys(p.m.roomFor), func(a, b [2]string) int { return strings.Compare(a[1], b[1]) }) {
		held, node := p.m.roomFor[key], key[1]
		if key[0] != c.execution.ID || !p.m.stamp.Before(held.until) || len(held.devices) == 0 {
			continue
		}
		p.holds = append(p.holds, planHold{from: p.m.stamp, fit: planFit{ok: true, node: node, devices: held.devices}, by: c.execution.ID, roomMade: true})
		notes = append(notes, fmt.Sprintf("the room made for it on %s is held for it until %s, and only work ahead of it may take it", node, formatInstant(held.until, time.UTC)))
	}
	if len(notes) == 0 {
		return ""
	}
	return "; " + strings.Join(notes, "; ")
}

func roomWaitReason(reason string) bool {
	return reason == "gpu_leased" || reason == "held_for_earlier" || reason == "gpu_memory_low" || strings.HasPrefix(reason, "insufficient_")
}

func (p *planner) aheadTakes(c *planCandidate, slots []planSlot, victims []*planLease) string {
	freed := map[string]bool{}
	for _, v := range victims {
		freed[v.id] = true
	}
	gone := func(id string) bool { return freed[id] }
	for _, w := range p.waited {
		e := w.c
		if e == c || e.gangID != "" || e.execution.Persistent && !e.execution.PersistentStrong || !roomWaitReason(w.reason) {
			continue
		}
		on := p.slotsFor(e.selectorJSON, false)
		for _, s := range slots {
			if !slices.ContainsFunc(on, func(x planExecutor) bool { return x.nodeID == s.fit.node }) {
				continue
			}
			if p.m.fit(s.fit.node, e.demand, p.ov, gone).ok {
				return e.label
			}
		}
	}
	return ""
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
			allStrong := true
			for _, node := range nodes {
				made := p.m.roomMade[node]
				if made.until.After(until) {
					until = made.until
				}
				allStrong = allStrong && made.strong
			}
			forWork := "finite work"
			if allStrong {
				forWork = "strong persistent work"
			}
			return planWait{reason: "room_made", node: nodes[0], message: strings.Join(nodes, ", ") + ": persistent work there was killed for " + forWork + ", which is given the room first; persistent work may start there again from " + formatInstant(until, time.UTC) + " at the latest, or once that work no longer waits there"}, true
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
		if target, ok = p.assign(ranks, options, newOverlay(), p.m.transientlyFreed); !ok {
			if _, ever := p.assign(ranks, options, newOverlay(), allFreed); ever {
				wait.message += "; held by strong persistent work, so nothing is held for it"
			} else {
				wait.message += "; no node can hold it, so nothing is held for it"
			}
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
		f := p.settledFit(p.m.fit(slot.fit.node, ranks[i].demand, all, noneFreed), ranks[i].demand, all, start)
		if !f.ok {
			if g, ok := p.fitYielding(slot.fit.node, ranks[i].demand, all); ok {
				f = g
			}
		}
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
