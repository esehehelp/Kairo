package data

import (
	"math"
	"slices"
	"sort"
	"time"
)

const (
	EvictionPolicyValue = "value"
	EvictionPolicyLRU   = "lru"

	DefaultEvictionHalfLife = 2 * time.Hour
	minWorkingSetTau        = 30 * time.Minute
	localDiskBytesPerSecond = 400e6
	defaultRawBytesPerSec   = 50e6
	defaultUnknownExecSec   = 3600.0
	defaultCacheRebuildSec  = 60.0
	transferOverheadFactor  = 1.25
	recentDescendantWeight  = 0.25
)

type ValueObject struct {
	ID                    string
	Kind                  string
	Lifecycle             string
	Project               string
	Name                  string
	Task                  string
	ProducerTaskID        string
	ProducerMissing       bool
	ContentBytes          int64
	PackBytes             int64
	ExecSeconds           float64
	ExecKnown             bool
	ExecNode              string
	UsesGPU               bool
	EligibleNodes         []string
	Inputs                []string
	LastUsedAt            time.Time
	CreatedAt             time.Time
	Reproducible          bool
	NonReproducibleReason string
	Dropped               bool
}

func (o *ValueObject) lastActive() time.Time {
	if !o.LastUsedAt.IsZero() && o.LastUsedAt.After(o.CreatedAt) {
		return o.LastUsedAt
	}
	return o.CreatedAt
}

func (o *ValueObject) transferBytes() int64 {
	if o.PackBytes > 0 {
		return o.PackBytes
	}
	if o.ContentBytes > 0 {
		return o.ContentBytes
	}
	return 0
}

func (o *ValueObject) regenerable() bool {
	return o.Lifecycle == LifecycleTemporal && !o.Dropped && o.ProducerTaskID != "" && !o.ProducerMissing && o.Reproducible
}

type locationKey struct {
	evictKind string
	storeID   string
	objectID  string
}

type ObjectLocation struct {
	EvictKind    string
	ObjectID     string
	StoreID      string
	NodeID       string
	Bytes        int64
	LastUsed     time.Time
	Durable      bool
	PackSource   bool
	PinnedReason string
	Order        EvictionOrder
}

func (l ObjectLocation) key() locationKey {
	return locationKey{evictKind: l.EvictKind, storeID: l.StoreID, objectID: l.ObjectID}
}

type PendingDemand struct {
	ObjectID string
	NodeID   string
	Count    int
}

type ValueScore struct {
	ObjectID        string        `json:"object_id"`
	Kind            string        `json:"kind"`
	ObjectKind      string        `json:"object_kind,omitempty"`
	Lifecycle       string        `json:"lifecycle,omitempty"`
	Project         string        `json:"project,omitempty"`
	Name            string        `json:"name,omitempty"`
	Task            string        `json:"task,omitempty"`
	StoreID         string        `json:"store_id"`
	NodeID          string        `json:"node_id"`
	Bytes           int64         `json:"bytes"`
	RegenSeconds    float64       `json:"regen_seconds"`
	DeltaSeconds    float64       `json:"delta_seconds"`
	ValuePerGiB     *float64      `json:"value_per_gib,omitempty"`
	DownstreamCount int           `json:"downstream_count"`
	Evictable       bool          `json:"evictable"`
	ProtectedReason string        `json:"protected_reason,omitempty"`
	LastUsedAt      string        `json:"last_used_at,omitempty"`
	Order           EvictionOrder `json:"-"`
	valuePerByte    float64
	lastUsed        time.Time
	locKey          locationKey
}

type ValueGraph struct {
	Now       time.Time
	HalfLife  time.Duration
	Objects   map[string]*ValueObject
	Locations []ObjectLocation
	Pending   []PendingDemand
	RawPeers  map[string][]string
	LinkBPS   func(srcNode, dstNode string) float64
	NodeSpeed func(node string, usesGPU bool) float64

	byObject map[string][]int
	children map[string][]string
	built    bool
}

func (g *ValueGraph) prepare() {
	if g.built {
		return
	}
	if g.Now.IsZero() {
		g.Now = time.Now().UTC()
	}
	if g.HalfLife <= 0 {
		g.HalfLife = DefaultEvictionHalfLife
	}
	g.byObject = make(map[string][]int, len(g.Objects))
	for i, loc := range g.Locations {
		if loc.EvictKind == EvictCache || loc.EvictKind == EvictRaw {
			continue
		}
		g.byObject[loc.ObjectID] = append(g.byObject[loc.ObjectID], i)
	}
	childSet := make(map[string]map[string]bool, len(g.Objects))
	for id, obj := range g.Objects {
		for _, in := range obj.Inputs {
			if in == "" || in == id {
				continue
			}
			if childSet[in] == nil {
				childSet[in] = map[string]bool{}
			}
			childSet[in][id] = true
		}
	}
	g.children = make(map[string][]string, len(childSet))
	for parent, set := range childSet {
		kids := make([]string, 0, len(set))
		for k := range set {
			kids = append(kids, k)
		}
		sort.Strings(kids)
		g.children[parent] = kids
	}
	g.built = true
}

func (g *ValueGraph) linkBytesPerSec(src, dst string) float64 {
	if src == dst {
		return localDiskBytesPerSecond
	}
	if g.LinkBPS != nil {
		if bps := g.LinkBPS(src, dst); bps > 0 {
			return bps
		}
	}
	return 100e6
}

func (g *ValueGraph) transferSeconds(obj *ValueObject, bytes int64, srcNode, dstNode string) float64 {
	if bytes <= 0 && obj != nil {
		bytes = obj.transferBytes()
	}
	if bytes <= 0 {
		return 0
	}
	if srcNode == dstNode {
		return float64(bytes) / localDiskBytesPerSecond
	}
	return float64(bytes) / g.linkBytesPerSec(srcNode, dstNode) * transferOverheadFactor
}

func (g *ValueGraph) execSecondsOn(obj *ValueObject, node string) float64 {
	base := obj.ExecSeconds
	if !obj.ExecKnown || base <= 0 {
		base = defaultUnknownExecSec
	}
	if g.NodeSpeed != nil && obj.ExecNode != "" && node != "" && obj.ExecNode != node {
		src := g.NodeSpeed(obj.ExecNode, obj.UsesGPU)
		dst := g.NodeSpeed(node, obj.UsesGPU)
		if src > 0 && dst > 0 {
			base *= src / dst
		}
	}
	return base
}

func (g *ValueGraph) hasLocal(objectID, nodeID string, removed map[locationKey]bool) bool {
	for _, idx := range g.byObject[objectID] {
		loc := g.Locations[idx]
		if removed[loc.key()] || loc.Durable || loc.PackSource {
			continue
		}
		if loc.NodeID == nodeID {
			return true
		}
	}
	return false
}

func (g *ValueGraph) hasAnyBackup(objectID string, removed map[locationKey]bool) bool {
	for _, idx := range g.byObject[objectID] {
		loc := g.Locations[idx]
		if removed[loc.key()] {
			continue
		}
		return true
	}
	return false
}

func (g *ValueGraph) bestFetch(objectID, dstNode string, removed map[locationKey]bool) (float64, bool) {
	obj := g.Objects[objectID]
	best := math.Inf(1)
	found := false
	for _, idx := range g.byObject[objectID] {
		loc := g.Locations[idx]
		if removed[loc.key()] {
			continue
		}
		var t float64
		if !loc.Durable && !loc.PackSource && loc.NodeID == dstNode {
			t = 0
		} else {
			bytes := loc.Bytes
			if obj != nil && obj.transferBytes() > 0 {
				bytes = obj.transferBytes()
			}
			t = g.transferSeconds(obj, bytes, loc.NodeID, dstNode)
		}
		if !found || t < best {
			best, found = t, true
		}
	}
	return best, found
}

func (g *ValueGraph) producerNode(obj *ValueObject, preferNode string) (string, bool) {
	if len(obj.EligibleNodes) == 0 {
		return preferNode, true
	}
	if preferNode != "" && slices.Contains(obj.EligibleNodes, preferNode) {
		return preferNode, true
	}
	bestNode := ""
	bestCost := math.Inf(1)
	for _, n := range obj.EligibleNodes {
		c := g.execSecondsOn(obj, n)
		if preferNode != "" && n != preferNode {
			c += g.transferSeconds(obj, obj.transferBytes(), n, preferNode)
		}
		if bestNode == "" || c < bestCost || c == bestCost && n < bestNode {
			bestNode, bestCost = n, c
		}
	}
	return bestNode, bestNode != ""
}

func (g *ValueGraph) MaterializeCost(objectID, targetNode string, removed map[locationKey]bool) (float64, bool) {
	g.prepare()
	if g.hasLocal(objectID, targetNode, removed) {
		return 0, true
	}
	fetchDirect, hasDirect := g.bestFetch(objectID, targetNode, removed)
	obj := g.Objects[objectID]
	if obj == nil {
		return fetchDirect, hasDirect
	}
	if !obj.regenerable() {
		return fetchDirect, hasDirect
	}

	type nodeObj struct {
		objID string
		node  string
	}
	recomputeCost := map[nodeObj]float64{}
	boundaryFetch := map[nodeObj]float64{}
	visiting := map[string]bool{}
	impossible := false

	var walk func(id, dst string)
	walk = func(id, dst string) {
		if impossible || g.hasLocal(id, dst, removed) {
			return
		}
		cur := g.Objects[id]
		fetchT, hasFetch := g.bestFetch(id, dst, removed)
		if cur == nil || !cur.regenerable() {
			if hasFetch {
				key := nodeObj{id, dst}
				if prev, ok := boundaryFetch[key]; !ok || fetchT < prev {
					boundaryFetch[key] = fetchT
				}
				return
			}
			impossible = true
			return
		}
		runNode, canRun := g.producerNode(cur, dst)
		if !canRun {
			if hasFetch {
				key := nodeObj{id, dst}
				if prev, ok := boundaryFetch[key]; !ok || fetchT < prev {
					boundaryFetch[key] = fetchT
				}
				return
			}
			impossible = true
			return
		}
		own := g.execSecondsOn(cur, runNode)
		if runNode != dst {
			own += g.transferSeconds(cur, cur.transferBytes(), runNode, dst)
		}
		if hasFetch && fetchT <= own {
			key := nodeObj{id, dst}
			if prev, ok := boundaryFetch[key]; !ok || fetchT < prev {
				boundaryFetch[key] = fetchT
			}
			return
		}
		key := nodeObj{id, runNode}
		if _, done := recomputeCost[key]; done {
			return
		}
		if visiting[id] {
			impossible = true
			return
		}
		visiting[id] = true
		for _, in := range cur.Inputs {
			walk(in, runNode)
		}
		delete(visiting, id)
		recomputeCost[key] = own
	}

	walk(objectID, targetNode)
	if impossible {
		if hasDirect {
			return fetchDirect, true
		}
		return math.Inf(1), false
	}
	total := 0.0
	for _, c := range recomputeCost {
		total += c
	}
	for _, c := range boundaryFetch {
		total += c
	}
	if hasDirect && fetchDirect < total {
		return fetchDirect, true
	}
	return total, true
}

func (g *ValueGraph) workingSetTau(storeID string, removed map[locationKey]bool) float64 {
	maxAge := 0.0
	anyLoc := false
	for _, loc := range g.Locations {
		if loc.StoreID != storeID || loc.Durable || loc.PackSource || removed[loc.key()] {
			continue
		}
		anyLoc = true
		if !loc.LastUsed.IsZero() {
			if age := g.Now.Sub(loc.LastUsed).Seconds(); age > maxAge {
				maxAge = age
			}
		}
	}
	hl := g.HalfLife.Seconds()
	if !anyLoc || maxAge <= 0 {
		return hl
	}
	tau := maxAge * 0.5
	if tau < minWorkingSetTau.Seconds() {
		tau = minWorkingSetTau.Seconds()
	}
	if tau > hl {
		tau = hl
	}
	return tau
}

func (g *ValueGraph) reachableDescendants(objectID string) map[string]bool {
	seen := map[string]bool{objectID: true}
	queue := []string{objectID}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, ch := range g.children[cur] {
			if !seen[ch] {
				seen[ch] = true
				queue = append(queue, ch)
			}
		}
	}
	return seen
}

func (g *ValueGraph) rawRefetchSeconds(sha, dstNode string, bytes int64) float64 {
	if bytes <= 0 {
		return 0
	}
	best := float64(bytes) / defaultRawBytesPerSec
	for _, peer := range g.RawPeers[sha] {
		if peer == dstNode {
			continue
		}
		if t := float64(bytes) / g.linkBytesPerSec(peer, dstNode) * transferOverheadFactor; t < best {
			best = t
		}
	}
	return best
}

func (g *ValueGraph) ScoreCandidate(loc ObjectLocation, removed map[locationKey]bool) ValueScore {
	g.prepare()
	score := ValueScore{
		ObjectID:   loc.ObjectID,
		Kind:       loc.EvictKind,
		ObjectKind: loc.Order.ObjectKind,
		StoreID:    loc.StoreID,
		NodeID:     loc.NodeID,
		Bytes:      loc.Bytes,
		Order:      loc.Order,
		lastUsed:   loc.LastUsed,
		locKey:     loc.key(),
	}
	if !loc.LastUsed.IsZero() {
		score.LastUsedAt = loc.LastUsed.UTC().Format(time.RFC3339)
	}
	obj := g.Objects[loc.ObjectID]
	if obj != nil {
		score.ObjectKind = obj.Kind
		score.Lifecycle = obj.Lifecycle
		score.Project = obj.Project
		score.Name = obj.Name
		score.Task = obj.Task
	}
	if loc.Durable {
		score.ProtectedReason = "durable copy"
		score.valuePerByte = math.Inf(1)
		return score
	}
	if loc.PinnedReason != "" {
		score.ProtectedReason = loc.PinnedReason
		score.valuePerByte = math.Inf(1)
		return score
	}

	tau := g.workingSetTau(loc.StoreID, removed)
	ageSelf := 0.0
	if !loc.LastUsed.IsZero() {
		ageSelf = max(0, g.Now.Sub(loc.LastUsed).Seconds())
	}
	decaySelf := expDecay(ageSelf, tau)
	size := float64(max(loc.Bytes, 1))

	switch loc.EvictKind {
	case EvictCache:
		score.RegenSeconds = defaultCacheRebuildSec
		score.DeltaSeconds = decaySelf * defaultCacheRebuildSec
		score.valuePerByte = score.DeltaSeconds / size
		score.ValuePerGiB = float64Ptr(score.valuePerByte * float64(1<<30))
		score.Evictable = true
		return score
	case EvictRaw:
		cost := g.rawRefetchSeconds(loc.ObjectID, loc.NodeID, loc.Bytes)
		score.RegenSeconds = cost
		score.DeltaSeconds = decaySelf * cost
		score.valuePerByte = score.DeltaSeconds / size
		score.ValuePerGiB = float64Ptr(score.valuePerByte * float64(1<<30))
		score.Evictable = true
		return score
	}

	without := make(map[locationKey]bool, len(removed)+1)
	for k, v := range removed {
		without[k] = v
	}
	without[loc.key()] = true

	if loc.EvictKind == EvictTemporal && obj != nil && !obj.Dropped {
		if !obj.Reproducible {
			why := "non-reproducible"
			if obj.NonReproducibleReason != "" {
				why += ": " + obj.NonReproducibleReason
			}
			score.ProtectedReason = why
			score.valuePerByte = math.Inf(1)
			return score
		}
		if obj.ProducerTaskID != "" && obj.ProducerMissing {
			score.ProtectedReason = "producer task is no longer declared"
			score.valuePerByte = math.Inf(1)
			return score
		}
	}

	if loc.EvictKind == EvictPlacement && obj != nil && !obj.Dropped && obj.Lifecycle == LifecycleDurable && !g.hasAnyBackup(loc.ObjectID, without) {
		score.ProtectedReason = "no other durable copy or pack remains"
		score.valuePerByte = math.Inf(1)
		return score
	}

	transientUnproduced := loc.EvictKind == EvictTemporal && obj != nil && (obj.Dropped || obj.ProducerTaskID == "")
	selfAfter, okSelf := g.MaterializeCost(loc.ObjectID, loc.NodeID, without)
	if !okSelf {
		if !transientUnproduced {
			score.ProtectedReason = "cannot be regenerated from remaining data"
			score.valuePerByte = math.Inf(1)
			return score
		}
		selfAfter = 0
	}

	desc := g.reachableDescendants(loc.ObjectID)
	deltaPending := 0.0
	affected := 0
	for _, pd := range g.Pending {
		if pd.Count <= 0 || !desc[pd.ObjectID] {
			continue
		}
		targetNode := pd.NodeID
		if targetNode == "" {
			targetNode = loc.NodeID
		}
		if pd.ObjectID != loc.ObjectID && g.hasLocal(pd.ObjectID, targetNode, removed) {
			continue
		}
		before, okB := g.MaterializeCost(pd.ObjectID, targetNode, removed)
		after, okA := g.MaterializeCost(pd.ObjectID, targetNode, without)
		if !okA && !transientUnproduced {
			score.ProtectedReason = "required to regenerate downstream " + pd.ObjectID
			score.valuePerByte = math.Inf(1)
			return score
		}
		if okB && okA && after > before {
			deltaPending += float64(pd.Count) * (after - before)
			affected += pd.Count
		}
	}

	delta := deltaPending + decaySelf*selfAfter
	for d := range desc {
		if d == loc.ObjectID || g.hasLocal(d, loc.NodeID, removed) {
			continue
		}
		objD := g.Objects[d]
		if objD == nil {
			continue
		}
		active := objD.lastActive()
		if active.IsZero() {
			continue
		}
		ageD := max(0, g.Now.Sub(active).Seconds())
		if ageD > 4.0*tau {
			continue
		}
		before, okB := g.MaterializeCost(d, loc.NodeID, removed)
		after, okA := g.MaterializeCost(d, loc.NodeID, without)
		if okB && okA && after > before {
			wD := recentDescendantWeight * expDecay(ageD, tau)
			delta += wD * (after - before)
			affected++
		}
	}

	score.RegenSeconds = selfAfter
	score.DeltaSeconds = delta
	score.valuePerByte = delta / size
	score.ValuePerGiB = float64Ptr(score.valuePerByte * float64(1<<30))
	score.DownstreamCount = affected
	score.Evictable = true
	return score
}

func expDecay(ageSec, tauSec float64) float64 {
	if ageSec <= 0 || tauSec <= 0 {
		return 1.0
	}
	steps := ageSec / tauSec
	if steps > 60.0 {
		steps = 60.0
	}
	return math.Pow(0.5, steps)
}

func float64Ptr(v float64) *float64 {
	return &v
}

func evictKindRank(kind string) int {
	switch kind {
	case EvictPlacement:
		return 0
	case EvictRaw:
		return 1
	case EvictCache:
		return 2
	case EvictTemporal:
		return 3
	default:
		return 4
	}
}

func scoreLess(a, b ValueScore) bool {
	if a.Evictable != b.Evictable {
		return a.Evictable
	}
	if a.valuePerByte != b.valuePerByte {
		if math.IsInf(a.valuePerByte, 1) || math.IsInf(b.valuePerByte, 1) {
			return a.valuePerByte < b.valuePerByte
		}
		diff := math.Abs(a.valuePerByte - b.valuePerByte)
		scale := max(math.Abs(a.valuePerByte), math.Abs(b.valuePerByte), 1e-12)
		if diff > 1e-9*scale {
			return a.valuePerByte < b.valuePerByte
		}
	}
	if !a.lastUsed.Equal(b.lastUsed) {
		return a.lastUsed.Before(b.lastUsed)
	}
	if ra, rb := evictKindRank(a.Kind), evictKindRank(b.Kind); ra != rb {
		return ra < rb
	}
	if a.StoreID != b.StoreID {
		return a.StoreID < b.StoreID
	}
	return a.ObjectID < b.ObjectID
}

func (g *ValueGraph) SelectEvictions(storeID string, needBytes int64) []ValueScore {
	g.prepare()
	if needBytes <= 0 {
		return nil
	}
	var pool []ObjectLocation
	for _, loc := range g.Locations {
		if loc.StoreID == storeID && !loc.Durable && !loc.PackSource {
			pool = append(pool, loc)
		}
	}
	if len(pool) == 0 {
		return nil
	}
	removed := map[locationKey]bool{}
	var chosen []ValueScore
	freed := int64(0)
	for freed < needBytes {
		bestIdx := -1
		var best ValueScore
		for i, loc := range pool {
			if removed[loc.key()] {
				continue
			}
			sc := g.ScoreCandidate(loc, removed)
			if !sc.Evictable {
				continue
			}
			if bestIdx < 0 || scoreLess(sc, best) {
				bestIdx, best = i, sc
			}
		}
		if bestIdx < 0 {
			break
		}
		removed[pool[bestIdx].key()] = true
		chosen = append(chosen, best)
		freed += best.Bytes
	}
	return chosen
}

func (g *ValueGraph) RankStore(storeID string) []ValueScore {
	g.prepare()
	var out []ValueScore
	for _, loc := range g.Locations {
		if (storeID != "" && loc.StoreID != storeID) || loc.Durable || loc.PackSource {
			continue
		}
		out = append(out, g.ScoreCandidate(loc, nil))
	}
	sort.SliceStable(out, func(i, j int) bool { return scoreLess(out[i], out[j]) })
	return out
}

func (g *ValueGraph) SelectEvictionsAny(storeID string, needBytes int64) []ValueScore {
	g.prepare()
	if needBytes <= 0 {
		return nil
	}
	var pool []ObjectLocation
	for _, loc := range g.Locations {
		if (storeID != "" && loc.StoreID != storeID) || loc.Durable || loc.PackSource {
			continue
		}
		pool = append(pool, loc)
	}
	if len(pool) == 0 {
		return nil
	}
	removed := map[locationKey]bool{}
	var chosen []ValueScore
	freed := int64(0)
	for freed < needBytes {
		bestIdx := -1
		var best ValueScore
		for i, loc := range pool {
			if removed[loc.key()] {
				continue
			}
			sc := g.ScoreCandidate(loc, removed)
			if !sc.Evictable {
				continue
			}
			if bestIdx < 0 || scoreLess(sc, best) {
				bestIdx, best = i, sc
			}
		}
		if bestIdx < 0 {
			break
		}
		removed[pool[bestIdx].key()] = true
		chosen = append(chosen, best)
		freed += best.Bytes
	}
	return chosen
}

func (g *ValueGraph) EvictableProtected(storeID string) map[locationKey]string {
	g.prepare()
	out := map[locationKey]string{}
	for _, loc := range g.Locations {
		if loc.StoreID != storeID || loc.Durable || loc.PackSource {
			continue
		}
		sc := g.ScoreCandidate(loc, nil)
		if !sc.Evictable {
			out[loc.key()] = sc.ProtectedReason
		}
	}
	return out
}
