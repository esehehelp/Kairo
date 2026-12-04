package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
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
	for _, e := range p.slotsFor(string(free), false) {
		transfer, ok := p.inputsTransfer(c.inputCosts, e.nodeID)
		if !ok || !inputsFit(c, e.nodeID) {
			continue
		}
		start, known, possible := p.expectedStart(c, ranks, e)
		if !possible {
			continue
		}
		n := nodeEstimate{Node: e.nodeID, TransferSeconds: transfer.Seconds()}
		if known {
			if s := p.m.speed(e.nodeID, ranks[0].demand); s > 0 && hereSpeed > 0 {
				n.SpeedRatio = s / hereSpeed
			}
			n.start, n.finish, n.known = start, expectedEnd(p.m.stamp, start, transfer, c.endsIn, n.SpeedRatio), true
			n.Start, n.Finish = instantString(start), instantString(n.finish)
		}
		est.Nodes = append(est.Nodes, n)
	}
	to, ok := inputsMove(est.Nodes, here, p.m.stamp, c.replannedAt)
	if !ok {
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
		f := p.m.fit(node, ranks[0].demand, p.overlayFor(nil), endedBy)
		p.holds = append(p.holds, planHold{from: from, fit: f, by: c.execution.ID})
		if n.known {
			p.claim(c, from, gone)
		}
		return
	}
}

func inputsMove(nodes []nodeEstimate, here string, now, replannedAt time.Time) (string, bool) {
	to, ok := bestMove(nodes, here, now)
	homePossible := hasEstimate(nodes, here)
	if !ok && !homePossible && len(nodes) > 0 {
		to, ok = nearestPossible(nodes), true
	}
	if ok && homePossible && !replannedAt.IsZero() && now.Sub(replannedAt) < replanSettle {
		ok = false
	}
	return to, ok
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

func inputsFit(c *planCandidate, node string) bool {
	var need int64
	for _, in := range c.inputCosts {
		if !in.Nodes[node] {
			need += in.Bring
		}
	}
	if need == 0 || c.inputRooms == nil {
		return true
	}
	room, ok := c.inputRooms[node]
	return ok && room.Holds(need)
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
