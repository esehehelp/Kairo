package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"kairo/internal/store/data"
	"kairo/internal/store/selectors"
)

const replanSettle = 30 * time.Minute

type inputsReplan struct {
	From             string         `json:"from"`
	To               string         `json:"to"`
	RemainingSeconds float64        `json:"remaining_seconds,omitempty"`
	Nodes            []nodeEstimate `json:"nodes"`
	selector         string
}

func (p *planner) planInputsNode(c *planCandidate, ranks []planRank) (planPlacement, bool) {
	if !c.nodeFromInputs || c.gangID != "" || c.output != nil {
		return planPlacement{}, false
	}
	here := selectors.Node(c.selectorJSON)
	free, err := selectors.PinNode(json.RawMessage(c.selectorJSON), "")
	if err != nil || here == "" {
		return planPlacement{}, false
	}
	est := inputsReplan{From: here, RemainingSeconds: c.endsIn.Seconds()}
	hereSpeed := p.m.speed(here, ranks[0].demand)
	slots := p.slotsFor(string(free), false)
	var homeShort string
	for _, e := range slots {
		transfer, ok := p.inputsTransfer(c.inputCosts, e.nodeID)
		if !ok {
			continue
		}
		if fits, why := inputsFit(c, e.nodeID); !fits {
			if e.nodeID == here {
				homeShort = why
			}
			continue
		}
		n := nodeEstimate{Node: e.nodeID, TransferSeconds: transfer.Seconds()}
		start, known, possible := p.expectedStart(c, ranks, e)
		if !possible {
			if e.nodeID == here {
				if n.Unavailable = p.unavailableNow(here, ranks[0].demand); n.Unavailable != "" {
					est.Nodes = append(est.Nodes, n)
				}
			}
			continue
		}
		if known {
			if s := p.m.speed(e.nodeID, ranks[0].demand); s > 0 && hereSpeed > 0 {
				n.SpeedRatio = s / hereSpeed
			}
			n.start, n.finish, n.known = start, expectedEnd(p.m.stamp, start, transfer, c.endsIn, n.SpeedRatio), true
			n.Start, n.Finish = instantString(start), instantString(n.finish)
		}
		est.Nodes = append(est.Nodes, n)
	}
	if len(est.Nodes) == 0 {
		if w, never := p.neverHeld(ranks[0].demand, slots); never {
			return planPlacement{wait: w}, true
		}
	}
	since := c.submitted
	if c.replannedAt.After(since) {
		since = c.replannedAt
	}
	to, ok := inputsMove(est.Nodes, here, p.m.stamp, c.replannedAt, p.m.stamp.Sub(since))
	if !ok {
		if c.inputsWait != "" && homeShort != "" {
			c.inputsWait += "; " + homeShort + ", and no other node can take it now"
		}
		if c.inputsWait != "" {
			p.holdForInputs(c, ranks, here, est.Nodes)
		}
		return planPlacement{}, false
	}
	pinned, err := selectors.PinNode(json.RawMessage(c.selectorJSON), to)
	if err != nil {
		return planPlacement{}, false
	}
	est.To, est.selector = to, string(pinned)
	p.holdForInputs(c, ranks, to, est.Nodes)
	return planPlacement{replan: &est, wait: planWait{reason: "replanned", node: to,
		message: fmt.Sprintf("planned again from %s onto %s, where it is expected to end sooner (its inputs brought there if they are not)", here, to)}}, true
}

func (p *planner) holdForInputs(c *planCandidate, ranks []planRank, node string, nodes []nodeEstimate) {
	for _, n := range nodes {
		if n.Node != node {
			continue
		}
		if n.Unavailable != "" {
			return
		}
		from := p.m.stamp.Add(time.Duration(n.TransferSeconds * float64(time.Second)))
		if n.known && n.start.After(from) {
			from = n.start
		}
		gone := map[string]bool{}
		for _, id := range p.m.leaseIDs {
			if end, ok := p.givesBack(id); ok && !end.After(from) && p.reaches(p.m.leases[id], map[string]bool{node: true}) {
				gone[id] = true
			}
		}
		endedBy := func(id string) bool { return gone[id] }
		f := p.m.fit(node, ranks[0].demand, p.overlayAt(c, from), endedBy)
		p.holds = append(p.holds, planHold{from: from, fit: f, by: c.execution.ID})
		if n.known {
			p.claim(c, from, gone)
		}
		return
	}
}

func inputsMove(nodes []nodeEstimate, here string, now, replannedAt time.Time, waited time.Duration) (string, bool) {
	to, ok := bestMove(nodes, here, now, waited)
	homePossible := hasEstimate(nodes, here)
	if !ok && !homePossible && len(nodes) > 0 {
		to, ok = nearestPossible(nodes), true
	}
	if ok && homePossible && !lastingUnavailable(nodes, here) && !replannedAt.IsZero() && now.Sub(replannedAt) < replanSettle {
		ok = false
	}
	return to, ok
}

func lastingUnavailable(nodes []nodeEstimate, node string) bool {
	for _, n := range nodes {
		if n.Node == node {
			return n.Unavailable != "" && n.Unavailable != "stale_observation" && n.Unavailable != "ram_unknown"
		}
	}
	return false
}

func hasEstimate(nodes []nodeEstimate, node string) bool {
	for _, n := range nodes {
		if n.Node == node {
			return true
		}
	}
	return false
}

func nearestPossible(nodes []nodeEstimate) string {
	best := nodes[0]
	for _, n := range nodes[1:] {
		if n.TransferSeconds < best.TransferSeconds || n.TransferSeconds == best.TransferSeconds && n.Node < best.Node {
			best = n
		}
	}
	return best.Node
}

func inputsFit(c *planCandidate, node string) (bool, string) {
	return inputsFitWith(c, node, 0)
}

func inputsFitWith(c *planCandidate, node string, output int64) (bool, string) {
	need := output
	for _, in := range c.inputCosts {
		if in.Nodes[node] {
			continue
		}
		if refused := c.inputRefusals[in.ObjectID][node]; refused != "" {
			return false, fmt.Sprintf("%s cannot take input %s: %s", node, in.Name, refused)
		}
		if !in.Fetching[node] {
			need += in.Bring
		}
	}
	if need == 0 || c.inputRooms == nil {
		return true, ""
	}
	room, ok := c.inputRooms[node]
	switch {
	case !ok:
		return false, node + " has no volatile store to bring its inputs to"
	case !room.Known:
		return false, fmt.Sprintf("%s cannot be known to hold its inputs (%d bytes to bring): its %s", node, need, room)
	case !room.Holds(need) && output > 0:
		return false, fmt.Sprintf("%s cannot hold its inputs and its run's output directory: %d bytes to bring; its %s", node, need, room)
	case !room.Holds(need):
		return false, fmt.Sprintf("%s cannot hold its inputs: %d bytes to bring; its %s", node, need, room)
	}
	return true, ""
}

func inputsReachable(costs []data.InputCost, node string) bool {
	for _, in := range costs {
		if !in.Nodes[node] && !in.Movable {
			return false
		}
	}
	return true
}

func (p *planner) inputsTransfer(costs []data.InputCost, node string) (time.Duration, bool) {
	var total time.Duration
	for _, in := range costs {
		if in.Nodes[node] {
			continue
		}
		if !in.Movable {
			return 0, false
		}
		best := time.Duration(-1)
		for from := range in.Nodes {
			if t := p.m.transferTime(in.Bytes, from, node); best < 0 || t < best {
				best = t
			}
		}
		if best < 0 {
			best = p.m.transferTime(in.Bytes, "", node)
		}
		total += best
	}
	return total, true
}

func replanInputsNodeTx(ctx context.Context, tx *sql.Tx, c *planCandidate, r *inputsReplan) (bool, error) {
	result, err := tx.ExecContext(ctx, `UPDATE execution_requests SET executor_selector_json=$1,replanned_at=$4 WHERE id=$2 AND state='waiting' AND node_from_inputs AND executor_selector_json=$3`, r.selector, c.execution.ID, c.selectorJSON, now())
	if err != nil {
		return false, err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return false, nil
	}
	c.selectorJSON = r.selector
	return true, appendCoordinationEventTx(ctx, tx, "execution_replanned", &c.execution.ProjectScopeID, "execution", c.execution.ID, nil, r)
}

func (p *planner) neverHeld(demand planDemand, slots []planExecutor) (planWait, bool) {
	seen := map[string]bool{}
	var shorts []string
	var first planFit
	for _, e := range slots {
		if seen[e.nodeID] {
			continue
		}
		seen[e.nodeID] = true
		f := p.m.fit(e.nodeID, demand, newOverlay(), allFreed)
		if f.ok || f.reason != "insufficient_gpu" && f.reason != "insufficient_ram" {
			return planWait{}, false
		}
		if first.reason == "" {
			first = f
		}
		shorts = append(shorts, f.message)
	}
	if len(shorts) == 0 {
		return planWait{}, false
	}
	message := "no node can ever hold it, even with all its work gone: " + strings.Join(shorts, "; ")
	if first.reason == "insufficient_gpu" {
		var largest int64
		var on []string
		for node := range seen {
			for _, g := range p.m.gpus[node] {
				switch {
				case !g.total.Valid:
				case g.total.Int64 > largest:
					largest, on = g.total.Int64, []string{node}
				case g.total.Int64 == largest:
					on = append(on, node)
				}
			}
		}
		if largest > 0 {
			sort.Strings(on)
			message += fmt.Sprintf("; the largest GPU is %s (%s)", formatBytes(largest), strings.Join(unique(on), ", "))
		}
	}
	return planWait{reason: first.reason, node: first.node, message: message}, true
}
