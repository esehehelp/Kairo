package store

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"kairo/internal/store/dbtx"
)

type planHold struct {
	from      time.Time
	fit       planFit
	by        string
	notBefore bool
	roomMade  bool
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
	if len(p.holds) == 0 {
		return p.ov
	}
	weak := c != nil && c.execution.Persistent && !c.execution.PersistentStrong
	var end time.Time
	if c != nil && c.endsIn > 0 {
		end = start.Add(c.endsIn)
	}
	ov := p.ov.clone()
	for _, h := range p.holds {
		if keep(h) && (!weak || h.roomMade) && (end.IsZero() || end.After(h.from)) {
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
	if c != nil && c.execution.Persistent && !c.execution.PersistentStrong && !p.persistentStays {
		p.persistentStays = true
		defer func() { p.persistentStays = false }()
	}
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
		marks := []time.Time{settled}
		for _, id := range p.m.speculating[slot.fit.node] {
			if at, ok := p.m.ramSettlesAt(id); ok {
				marks = append(marks, at)
			}
		}
		slices.SortFunc(marks, time.Time.Compare)
		fitsAt := func(at time.Time) bool {
			if at.Before(p.m.stamp) {
				at = p.m.stamp
			}
			p.m.growthGone, p.m.ramSettledBy = !at.Before(settled), at
			defer func() { p.m.growthGone, p.m.ramSettledBy = false, time.Time{} }()
			return p.m.fit(slot.fit.node, ranks[i].demand, p.overlayAt(c, at), freed).ok
		}
		settle := func(at time.Time) (time.Time, bool) {
			for moved := true; moved; {
				moved = false
				for id := range gone {
					t, ok := p.freeFrom(id, at, run)
					if !ok {
						return at, false
					}
					if t.After(at) {
						at, moved = t, true
					}
				}
			}
			return at, true
		}
		at := p.m.stamp
		fits := fitsAt(at)
		fitsBefore := func(end time.Time, known bool) bool {
			for _, mark := range marks {
				if !at.Before(mark) || known && !end.After(mark) {
					continue
				}
				if t, ok := settle(mark); ok && fitsAt(t) {
					at = t
					return true
				}
			}
			return false
		}
		for _, id := range inTheWay {
			if fits {
				break
			}
			end, known := p.givesBackFor(id, run)
			if fits = fitsBefore(end, known); fits {
				break
			}
			if !known {
				break
			}
			gone[id] = true
			if end.After(at) {
				at = end
			}
			at, _ = settle(at)
			fits = fitsAt(at)
		}
		if !fits {
			fits = fitsBefore(time.Time{}, false)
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

func (p *planner) settledFit(f planFit, demand planDemand, ov planOverlay, at time.Time) planFit {
	if f.reason != "ram_unknown" {
		return f
	}
	p.m.ramSettledBy = at
	defer func() { p.m.ramSettledBy = time.Time{} }()
	return p.m.fit(f.node, demand, ov, noneFreed)
}

func (p *planner) givesBack(id string) (time.Time, bool) {
	return p.givesBackFor(id, 0)
}

func (p *planner) givesBackFor(id string, run time.Duration) (time.Time, bool) {
	return p.freeFrom(id, time.Time{}, run)
}

func (p *planner) freeFrom(id string, from time.Time, run time.Duration) (time.Time, bool) {
	if l := p.m.leases[id]; p.persistentStays && l != nil && l.weakPersistent() && !l.terminating && !l.suspending {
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
		if !w.forever && !w.until.After(at) {
			continue
		}
		if run > 0 && !at.Add(run).After(w.from) {
			return at, true
		}
		if w.forever {
			return time.Time{}, false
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
	w := planClaim{from: start, forever: c.execution.PersistentStrong}
	if !w.forever {
		run := c.endsIn
		if run <= 0 {
			run = unknownRunTime
		}
		w.until = start.Add(run)
	}
	for id := range gone {
		at, _ := slices.BinarySearchFunc(p.claimed[id], w, func(a, b planClaim) int { return a.from.Compare(b.from) })
		p.claimed[id] = slices.Insert(p.claimed[id], at, w)
	}
}

type planClaim struct {
	from, until time.Time
	forever     bool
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
	if len(f.gpus) == len(f.devices) {
		order := make([]int, len(f.devices))
		for i := range order {
			order[i] = i
		}
		leased := func(i int) bool {
			d := p.m.devices[f.devices[order[i]]]
			return d != nil && d.lease != ""
		}
		sort.SliceStable(order, func(a, b int) bool { return !leased(a) && leased(b) })
		held.devices, held.gpus = make([]string, keep), make([]string, keep)
		for i := range keep {
			held.devices[i], held.gpus[i] = f.devices[order[i]], f.gpus[order[i]]
		}
	}
	need := map[capKey]int64{}
	for _, c := range p.m.capacityDemands(f.node, demand) {
		need[capKey{f.node, c.kind, c.filesystem}] += c.quantity
	}
	if demand.ramNeed > 0 {
		need[capKey{f.node, "ram", ""}] += demand.ramNeed
	}
	held.capacity = nil
	for _, c := range f.capacity {
		if want, ok := need[c.key]; ok {
			row := p.m.capacity[c.key]
			now, _ := p.m.available(c.key, row, noneFreed)
			then, _ := p.m.available(c.key, row, freed)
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
		p.ov.place(s.fit, c.execution.ID)
	}
}

func (p *planner) makeRoom(c *planCandidate, ranks []planRank, target []planSlot, ov planOverlay) ([]*planLease, []planSlot, bool) {
	servers, _ := p.speculatingServers(target)
	p.m.unspeculated = servers
	defer func() { p.m.unspeculated = nil }()
	held := p.contention(ranks, target, ov)
	pool := p.contended(c, p.victimPool(c, target), held)
	p.persistentStays = true
	start, _, known := p.startFreeing(c, ranks, target)
	p.persistentStays = false
	if known && start.Sub(p.m.stamp) <= roomPatience {
		pool = slices.DeleteFunc(pool, func(l *planLease) bool { return l.weakPersistent() && !l.terminating })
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
	if len(servers) == 0 {
		return picked, slots, true
	}
	p.m.unspeculated = nil
	if slots, ok = fits(chosen); ok {
		return picked, slots, true
	}
	if p.measuring == "" {
		p.measuring = p.measuredNote(servers, chosen)
	}
	return nil, nil, false
}

func (p *planner) speculatingServers(target []planSlot) (map[string]bool, []string) {
	var servers map[string]bool
	var overdue []string
	for _, s := range target {
		for _, id := range p.m.speculating[s.fit.node] {
			l := p.m.leases[id]
			if l == nil || !l.weakPersistent() || l.terminating || l.suspending {
				continue
			}
			if started, err := time.Parse(time.RFC3339Nano, l.attemptStarted); err != nil || !p.m.stamp.Before(started.Add(ramMeasureWait*p.m.policy.RAMSettle)) {
				overdue = append(overdue, id)
				continue
			}
			if servers == nil {
				servers = map[string]bool{}
			}
			servers[id] = true
		}
	}
	return servers, overdue
}

func (p *planner) measuringNote(ranks []planRank, target []planSlot, ov planOverlay) string {
	servers, overdue := p.speculatingServers(target)
	note := ""
	for _, id := range overdue {
		note += fmt.Sprintf("; %s's RAM was never measured in the %s since it started, so it may be stopped for it", p.m.leaseLabel(id), formatAbout(ramMeasureWait*p.m.policy.RAMSettle))
	}
	if len(servers) == 0 {
		return note
	}
	p.m.unspeculated = servers
	defer func() { p.m.unspeculated = nil }()
	for i, s := range target {
		if !p.m.fit(s.fit.node, ranks[i].demand, ov, noneFreed).ok {
			return note
		}
	}
	return p.measuredNote(servers, nil) + note
}

func (p *planner) measuredNote(servers, chosen map[string]bool) string {
	var waits []string
	for _, id := range p.m.leaseIDs {
		if !servers[id] || chosen[id] {
			continue
		}
		l := p.m.leases[id]
		wait := p.m.leaseLabel(id) + "'s RAM to be measured"
		if started, err := time.Parse(time.RFC3339Nano, l.attemptStarted); err == nil {
			wait += ", until " + formatInstant(started.Add(p.m.policy.RAMSettle), time.UTC)
		}
		waits = append(waits, wait)
	}
	if len(waits) == 0 {
		return ""
	}
	return "; nothing is stopped for it: it waits for " + strings.Join(waits, " and ")
}

func (p *planner) victimPool(c *planCandidate, target []planSlot) []*planLease {
	if c.execution.Persistent && !c.execution.PersistentStrong {
		return nil
	}
	var pool []*planLease
	nodes := map[string]bool{}
	for _, s := range target {
		nodes[s.fit.node] = true
	}
	for _, id := range p.m.leaseIDs {
		l := p.m.leases[id]
		if p.victims[id] || l.persistentStrong || !(l.weakPersistent() || l.bench) || l.bench && c.bench || !(l.victim || l.suspending || l.terminating) || !p.reaches(l, nodes) {
			continue
		}
		if l.weakPersistent() && !l.terminating && p.m.stamp.Before(p.m.roomKills[[2]string{c.execution.ID, l.nodeID}].until()) {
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
		if demand.ramNeed > 0 {
			key := capKey{node, "ram", ""}
			need[key] += demand.ramNeed
			if f.chosen(key) < demand.ramNeed {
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
				if q <= 0 || key.node != node || !(short[key] || diskShort && key.kind == "disk") || key.kind == "cpu" && l.weakPersistent() {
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

func (p *planner) contended(c *planCandidate, pool []*planLease, held map[string]leaseContention) []*planLease {
	return slices.DeleteFunc(pool, func(l *planLease) bool {
		k, holds := held[l.id]
		return !holds || !c.execution.PersistentStrong && l.weakPersistent() && !k.outweighed
	})
}

func (p *planner) stillShort(c *planCandidate, ranks []planRank, target []planSlot, ov planOverlay) planWait {
	pool := p.contended(c, p.victimPool(c, target), p.contention(ranks, target, ov))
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
