package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/selectors"
)

const moveMinGain = 10 * time.Minute

const moveFromUnknownWithin = time.Hour

const landingFailedFor = time.Hour

type candidateOutput struct {
	runID   string
	reason  string
	due     string
	dueNode string
	home    *data.OutputHome
	landing *landingView
	runBusy bool
	sized   bool
	rooms   map[string]data.StoreRoom
}

type landingView struct {
	reason, state, fromRun, node, source, problem string
	bytes                                         int64
	created, bringing                             time.Time
	failed                                        map[string]time.Time
}

type planMove struct {
	to       string
	home     data.OutputHome
	estimate moveEstimate
}

type moveEstimate struct {
	RunID            string         `json:"run_id"`
	Bytes            int64          `json:"bytes"`
	From             string         `json:"from"`
	To               string         `json:"to"`
	RemainingSeconds float64        `json:"remaining_seconds,omitempty"`
	Nodes            []nodeEstimate `json:"nodes"`
	declined         []string
}

type nodeEstimate struct {
	Node            string  `json:"node"`
	Start           string  `json:"start,omitempty"`
	TransferSeconds float64 `json:"transfer_seconds"`
	SpeedRatio      float64 `json:"speed_ratio,omitempty"`
	Finish          string  `json:"finish,omitempty"`
	Unavailable     string  `json:"unavailable,omitempty"`
	start           time.Time
	finish          time.Time
	known           bool
}

func loadCandidateOutputs(ctx context.Context, tx *sql.Tx, m *planModel, candidates []*planCandidate, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	outputs := map[string]*candidateOutput{}
	published := map[string]string{}
	var runs []string
	recent := m.stamp.Add(-landingOrderWait).UTC().Format(time.RFC3339Nano)
	err := eachRow(ctx, tx, `SELECT e.id,`+data.ExecutionRunID+`,COALESCE(o.reason,''),
		CASE WHEN e.submitted_at::timestamptz>=$2::timestamptz THEN COALESCE(ck.execution_id,'') ELSE '' END,e.executor_selector_json
		FROM execution_requests e`+data.ExecutionRunJoins+` LEFT JOIN commands ck ON ck.id=e.input_checkpoint_command_id WHERE e.id=ANY($1::text[])`, []any{ids, recent}, func(rows *sql.Rows) error {
		o := &candidateOutput{}
		var id, from, selector string
		if err := rows.Scan(&id, &o.runID, &o.reason, &from, &selector); err != nil {
			return err
		}
		if node := selectors.Node(selector); from != "" && node != "" {
			published[id], o.dueNode = from, node
		}
		outputs[id] = o
		runs = append(runs, o.runID)
		return nil
	})
	if err != nil {
		return err
	}
	homes := map[string]*data.OutputHome{}
	sized := map[string]bool{}
	err = eachRow(ctx, tx, `SELECT DISTINCT ON (o.run_id) o.run_id,o.store_id,o.executor_id,x.node_id,o.root,o.path,o.bytes
		FROM run_outputs o JOIN executors x ON x.id=o.executor_id WHERE o.run_id=ANY($1::text[]) AND o.state='active' ORDER BY o.run_id,o.updated_at DESC`, []any{runs}, func(rows *sql.Rows) error {
		h := &data.OutputHome{}
		var bytes sql.NullInt64
		if err := rows.Scan(&h.RunID, &h.StoreID, &h.ExecutorID, &h.NodeID, &h.Root, &h.Path, &bytes); err != nil {
			return err
		}
		h.Bytes, sized[h.RunID] = bytes.Int64, bytes.Valid
		homes[h.RunID] = h
		return nil
	})
	if err != nil {
		return err
	}
	landings := map[string]*landingView{}
	busy := map[string]string{}
	err = eachRow(ctx, tx, `SELECT l.execution_id,l.run_id,l.reason,l.state,l.from_run_id,l.node_id,COALESCE(l.source_node_id,src.node_id,''),COALESCE(l.problem,''),
		COALESCE(l.bytes,src.bytes,0),l.created_at,l.updated_at,COALESCE(l.bringing_at,''),l.failed_nodes::text FROM output_landings l
		LEFT JOIN LATERAL (SELECT x.node_id,o.bytes FROM run_outputs o JOIN executors x ON x.id=o.executor_id
			WHERE o.run_id=l.from_run_id AND o.state='active' AND (l.from_store_id IS NULL OR o.store_id=l.from_store_id) ORDER BY o.updated_at DESC LIMIT 1) src ON true
		WHERE l.execution_id=ANY($1::text[]) OR l.run_id=ANY($2::text[]) AND l.state IN('waiting','packing','bringing','placed')`, []any{ids, runs}, func(rows *sql.Rows) error {
		var execution, run, created, updated, bringing, failed string
		l := &landingView{}
		if err := rows.Scan(&execution, &run, &l.reason, &l.state, &l.fromRun, &l.node, &l.source, &l.problem, &l.bytes, &created, &updated, &bringing, &failed); err != nil {
			return err
		}
		l.created = instantOr(created, m.stamp)
		if bringing != "" {
			l.bringing = instantOr(bringing, m.stamp)
		}
		var at map[string]string
		_ = json.Unmarshal([]byte(failed), &at)
		l.failed = map[string]time.Time{}
		for node, when := range at {
			l.failed[node] = instantOr(when, m.stamp)
		}
		if _, ok := l.failed[l.node]; !ok && l.state == data.LandingFailed {
			l.failed[l.node] = instantOr(updated, m.stamp)
		}
		landings[execution] = l
		if l.state != data.LandingDone && l.state != data.LandingFailed {
			busy[run] = execution
		}
		return nil
	})
	if err != nil {
		return err
	}
	var declared []machine.Store
	if len(homes) > 0 {
		if declared, err = data.DeclaredStores(ctx, tx); err != nil {
			return err
		}
	}
	m.landable = map[string]bool{}
	for _, d := range declared {
		if d.Class != machine.StoreVolatile {
			continue
		}
		for _, e := range m.executors {
			if e.nodeID == d.Node && (d.Executor == "" || d.Executor == e.id) {
				m.landable[d.Node] = true
			}
		}
	}
	var rooms map[string]data.StoreRoom
	for _, c := range candidates {
		o := outputs[c.execution.ID]
		if o == nil {
			continue
		}
		if h := homes[o.runID]; h != nil && data.OutputOwnership(declared, h.NodeID, h.StoreID, h.Root, h.Path, h.RunID) == "" {
			o.home, o.sized = h, sized[h.RunID]
			if o.reason == "continuation" {
				if rooms == nil {
					if rooms, err = inputRoomsTx(ctx, tx, declared); err != nil {
						return err
					}
				}
				o.rooms = rooms
			}
		}
		o.landing = landings[c.execution.ID]
		if other, ok := busy[o.runID]; ok && other != c.execution.ID {
			o.runBusy = true
		}
		if from := published[c.execution.ID]; from != "" && o.home == nil && o.landing == nil {
			fromRun, err := data.RunIDTx(ctx, tx, from)
			if err != nil {
				return err
			}
			if fromRun != o.runID {
				o.due = fromRun
			}
		}
		if o.home != nil || o.landing != nil || o.due != "" {
			c.output = o
		}
	}
	return nil
}

const landingOrderWait = 10 * time.Minute

func (m *planModel) transferTime(bytes int64, a, b string) time.Duration {
	seconds := float64(max(bytes, 0))/m.perf.Link(a, b)*1.25 + 30
	return time.Duration(seconds * float64(time.Second))
}

func (m *planModel) speed(node string, demand planDemand) float64 {
	if m.perf == nil {
		return 0
	}
	gpus := false
	for _, g := range demand.gpus {
		gpus = gpus || g.count > 0
	}
	if !gpus {
		return m.perf.CPU[node]
	}
	var sum float64
	n := 0
	for _, g := range m.gpus[node] {
		if v, ok := m.perf.GPU[g.device]; ok {
			sum += v
			n++
		}
	}
	if n == 0 {
		return 0
	}
	return sum / float64(n)
}

func (p *planner) planOutput(c *planCandidate, ranks []planRank, options [][]planExecutor) (planPlacement, bool) {
	o := c.output
	c.stayed = ""
	if o == nil {
		return planPlacement{}, false
	}
	if o.due != "" && o.landing == nil && o.home == nil {
		return planPlacement{wait: planWait{reason: "output_moving", node: o.dueNode,
			message: "the output of run " + o.due + ", which holds its checkpoint, is yet to be ordered brought to " + o.dueNode}}, true
	}
	if l := o.landing; l != nil {
		switch l.state {
		case data.LandingWaiting, data.LandingPacking, data.LandingBringing:
			from := l.source
			if from == "" && o.home != nil {
				from = o.home.NodeID
			}
			if from == "" {
				from = l.node
			}
			begun := p.m.stamp
			if l.state == data.LandingBringing && !l.bringing.IsZero() {
				begun = l.bringing
			}
			ready, held := begun.Add(p.m.transferTime(l.bytes, from, l.node)), true
			if c.nodeFromInputs {
				inputs, ok := p.inputsTransfer(c.inputCosts, l.node)
				if ready.Before(p.m.stamp) {
					ready = p.m.stamp
				}
				ready, held = ready.Add(inputs), ok
			}
			if held {
				p.holdForLanding(c, ranks, l, ready)
			}
			return planPlacement{wait: planWait{reason: "output_moving", node: l.node, message: landingMessage(o, l)}}, true
		case data.LandingFailed:
			if l.reason == data.LandingCheckpoint {
				return planPlacement{wait: planWait{reason: "output_unavailable", node: l.node,
					message: "the output of run " + l.fromRun + ", which holds its checkpoint, was not brought to " + l.node + ": " + l.problem}}, true
			}
		}
	}
	h := o.home
	if h == nil {
		return planPlacement{}, false
	}
	if why := p.whyStays(c, o, h); why != "" {
		c.stayed = "it does not move: " + why
	} else {
		est, ok := p.chooseNode(c, ranks, options, *h, o.landing.failedTo(p.m.stamp))
		if ok {
			move := &planMove{to: est.To, home: *h, estimate: est}
			ready := p.m.stamp
			for _, n := range est.Nodes {
				if n.Node == est.To {
					ready = n.begins(p.m.stamp)
				}
			}
			p.holdForLanding(c, ranks, &landingView{node: est.To, bytes: h.Bytes, created: p.m.stamp, fromRun: h.RunID}, ready)
			return planPlacement{move: move, wait: planWait{reason: "output_moving", node: est.To,
				message: fmt.Sprintf("its run's output directory (%s) is to be brought from %s to %s, where it is expected to end sooner", formatBytes(h.Bytes), h.NodeID, est.To)}}, true
		}
		c.stayed = "not moved: " + stayedReasons(est, h.NodeID, p.m.stamp)
	}
	var here []planExecutor
	for _, e := range options[0] {
		if e.nodeID == h.NodeID {
			here = append(here, e)
		}
	}
	for _, e := range here {
		if e.id == h.ExecutorID {
			here = []planExecutor{e}
			break
		}
	}
	if len(here) == 0 {
		message := "its run's output directory (its checkpoint) is on " + h.NodeID + ", where no live executor matches its executor labels"
		if c.stayed != "" {
			message += " (" + c.stayed + ")"
			c.stayed = ""
		}
		return planPlacement{wait: planWait{reason: "output_elsewhere", node: h.NodeID, message: message}}, true
	}
	options[0] = here
	return planPlacement{}, false
}

func (c *planCandidate) followsOutput() *data.OutputHome {
	if !c.nodeFromInputs || c.gangID != "" || c.output == nil {
		return nil
	}
	return c.output.home
}

func (p *planner) outputOptions(c *planCandidate, options [][]planExecutor) [][]planExecutor {
	if c.followsOutput() == nil {
		return options
	}
	free, err := selectors.PinNode(json.RawMessage(c.selectorJSON), "")
	if err != nil {
		return options
	}
	slots := p.slotsFor(string(free), false)
	if len(slots) == 0 {
		return options
	}
	return [][]planExecutor{slots}
}

func (p *planner) followOutput(c *planCandidate) (planPlacement, bool) {
	h := c.followsOutput()
	here := selectors.Node(c.selectorJSON)
	if h == nil || here == h.NodeID {
		return planPlacement{}, false
	}
	pinned, err := selectors.PinNode(json.RawMessage(c.selectorJSON), h.NodeID)
	if err != nil {
		return planPlacement{}, false
	}
	return planPlacement{replan: &inputsReplan{From: here, To: h.NodeID, selector: string(pinned)}, wait: planWait{reason: "replanned", node: h.NodeID,
		message: fmt.Sprintf("planned again from %s onto %s, where its run's output directory (its checkpoint) is (its inputs brought there if they are not)", here, h.NodeID)}}, true
}

func landingMessage(o *candidateOutput, l *landingView) string {
	switch {
	case l.state == data.LandingWaiting && l.problem != "":
		return "the state of run " + l.fromRun + " at its checkpoint is to be brought to " + l.node + ": " + l.problem
	case l.state == data.LandingWaiting:
		return "the output of run " + l.fromRun + ", which holds its checkpoint, is to be brought to " + l.node + " once packed"
	case l.reason == data.LandingCheckpoint:
		return fmt.Sprintf("the output of run %s, which holds its checkpoint (%s), is being brought to %s", l.fromRun, formatBytes(l.bytes), l.node)
	case l.state == data.LandingPacking:
		return fmt.Sprintf("its run's output directory (%s) is being packed to be brought to %s, where it is expected to end sooner", formatBytes(l.bytes), l.node)
	}
	return fmt.Sprintf("its run's output directory (%s) is being brought to %s, where it is expected to end sooner", formatBytes(l.bytes), l.node)
}

func (p *planner) holdForLanding(c *planCandidate, ranks []planRank, l *landingView, ready time.Time) {
	if l.node == "" {
		return
	}
	from := ready
	if from.Before(p.m.stamp) {
		from = p.m.stamp
	}
	demand := ranks[0].demand
	f := p.m.fit(l.node, demand, p.overlayAt(c, from), noneFreed)
	if !f.ok {
		if freed := p.m.fit(l.node, demand, newOverlay(), p.m.transientlyFreed); freed.ok {
			if start, gones, known := p.startFreeing(c, ranks[:1], []planSlot{{rank: ranks[0].rank, fit: freed}}); known {
				if start.After(from) {
					from = start
				}
				all := p.overlayAt(c, from)
				f = p.heldPart(p.settledFit(p.m.fit(l.node, demand, all, noneFreed), demand, all, from), demand, all, gones[0])
				p.claim(c, from, gones[0])
			}
		}
	}
	p.holds = append(p.holds, planHold{from: from, fit: f, by: c.execution.ID})
}

func (p *planner) expectedStart(c *planCandidate, ranks []planRank, e planExecutor) (start time.Time, known, possible bool) {
	if p.m.fit(e.nodeID, ranks[0].demand, p.overlayFor(c), noneFreed).ok {
		return p.m.stamp, true, true
	}
	f := p.m.fit(e.nodeID, ranks[0].demand, newOverlay(), p.m.transientlyFreed)
	if !f.ok {
		return time.Time{}, false, false
	}
	start, known = p.startAt(c, ranks, []planSlot{{executor: e, rank: ranks[0].rank, fit: f}})
	return start, known, true
}

func (p *planner) unavailableNow(node string, demand planDemand) string {
	if p.m.neverHolds(node, demand, p.m.keptOn) != "" {
		return ""
	}
	if f := p.m.fit(node, demand, newOverlay(), p.m.transientlyFreed); !f.terminal {
		return f.reason
	}
	return ""
}

func (l *landingView) movable() bool {
	return l == nil || l.state == data.LandingFailed && l.reason != data.LandingCheckpoint
}

func (l *landingView) failedTo(now time.Time) map[string]bool {
	nodes := map[string]bool{}
	if l == nil {
		return nodes
	}
	for node, at := range l.failed {
		if now.Before(at.Add(landingFailedFor)) {
			nodes[node] = true
		}
	}
	return nodes
}

func instantOr(s string, fallback time.Time) time.Time {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil && !t.IsZero() {
		return t
	}
	return fallback
}

func (p *planner) chooseNode(c *planCandidate, ranks []planRank, options [][]planExecutor, h data.OutputHome, failed map[string]bool) (moveEstimate, bool) {
	est := moveEstimate{RunID: h.RunID, Bytes: h.Bytes, From: h.NodeID, RemainingSeconds: c.endsIn.Seconds()}
	homeSpeed := p.m.speed(h.NodeID, ranks[0].demand)
	seen := map[string]bool{}
	decline := func(node, why string) {
		est.declined = append(est.declined, node+": "+why)
	}
	for _, e := range options[0] {
		if seen[e.nodeID] {
			continue
		}
		seen[e.nodeID] = true
		if e.nodeID != h.NodeID && !p.m.landable[e.nodeID] {
			decline(e.nodeID, "no volatile store there takes its output")
			continue
		}
		if e.nodeID != h.NodeID && failed[e.nodeID] {
			decline(e.nodeID, "bringing its output there failed less than "+formatAbout(landingFailedFor)+" ago")
			continue
		}
		var transfer time.Duration
		if e.nodeID != h.NodeID {
			if room, ok := c.output.rooms[e.nodeID]; ok && !room.Holds(h.Bytes) {
				decline(e.nodeID, "no room for its output ("+formatBytes(h.Bytes)+")")
				continue
			}
			transfer = p.m.transferTime(h.Bytes, h.NodeID, e.nodeID)
		}
		if c.nodeFromInputs {
			var moved int64
			if e.nodeID != h.NodeID {
				moved = h.Bytes
			}
			inputs, ok := p.inputsTransfer(c.inputCosts, e.nodeID)
			if fits, _ := inputsFitWith(c, e.nodeID, moved); !ok || !fits {
				if e.nodeID != h.NodeID {
					decline(e.nodeID, "no room for its inputs with its output")
				}
				continue
			}
			transfer += inputs
		}
		n := nodeEstimate{Node: e.nodeID, TransferSeconds: transfer.Seconds()}
		start, known, possible := p.expectedStart(c, ranks, e)
		if !possible {
			if e.nodeID == h.NodeID {
				if n.Unavailable = p.unavailableNow(h.NodeID, ranks[0].demand); n.Unavailable != "" {
					est.Nodes = append(est.Nodes, n)
				}
			} else {
				decline(e.nodeID, p.whyNotThere(e.nodeID, ranks[0].demand))
			}
			continue
		}
		if known {
			if s := p.m.speed(e.nodeID, ranks[0].demand); s > 0 && homeSpeed > 0 {
				n.SpeedRatio = s / homeSpeed
			}
			n.start, n.finish, n.known = start, expectedEnd(p.m.stamp, start, transfer, c.endsIn, n.SpeedRatio), true
			n.Start, n.Finish = instantString(start), instantString(n.finish)
		}
		est.Nodes = append(est.Nodes, n)
	}
	to, ok := bestMove(est.Nodes, h.NodeID, p.m.stamp, p.m.stamp.Sub(c.submitted))
	est.To = to
	return est, ok
}

func (p *planner) whyStays(c *planCandidate, o *candidateOutput, h *data.OutputHome) string {
	if _, live := p.m.executor(h.ExecutorID); !live {
		return "the executor holding its output, " + h.ExecutorID + ", is not live"
	}
	switch {
	case c.gangID != "":
		return "it is a gang member"
	case o.reason != "continuation":
		return "only the continuation of a suspended run moves, and this is a " + o.reason
	case !o.landing.movable():
		return "its output was brought to " + o.landing.node + " for it"
	case !o.sized:
		return "the size of its run's output is not yet known"
	case o.runBusy:
		return "its run's output is being brought for another execution"
	}
	return ""
}

func (p *planner) whyNotThere(node string, demand planDemand) string {
	why := p.m.fit(node, demand, newOverlay(), p.m.transientlyFreed).message
	if why == "" {
		why = p.m.neverHolds(node, demand, p.m.keptOn)
	}
	if why = strings.TrimPrefix(why, node+": "); why == "" {
		return "it cannot start there"
	}
	return why
}

func stayedReasons(est moveEstimate, home string, now time.Time) string {
	var at *nodeEstimate
	for i := range est.Nodes {
		if est.Nodes[i].Node == home {
			at = &est.Nodes[i]
		}
	}
	parts := append([]string(nil), est.declined...)
	for _, n := range est.Nodes {
		switch {
		case n.Node == home:
		case !n.known:
			parts = append(parts, n.Node+": when it could start there is not known")
		case at != nil && at.known:
			parts = append(parts, fmt.Sprintf("%s: it would end there in about %s, here in about %s", n.Node, formatAbout(n.finish.Sub(now)), formatAbout(at.finish.Sub(now))))
		default:
			parts = append(parts, fmt.Sprintf("%s: it would start there in about %s", n.Node, formatAbout(n.begins(now).Sub(now))))
		}
	}
	if len(parts) == 0 {
		return "no live executor on another node matches its executor labels"
	}
	return strings.Join(parts, "; ")
}

func expectedEnd(now, start time.Time, transfer, run time.Duration, ratio float64) time.Time {
	begin := start
	if arrive := now.Add(transfer); arrive.After(begin) {
		begin = arrive
	}
	if ratio > 0 {
		run = time.Duration(float64(run) / ratio)
	}
	return begin.Add(run)
}

func bestMove(nodes []nodeEstimate, home string, now time.Time, waited time.Duration) (string, bool) {
	var at, best *nodeEstimate
	for i := range nodes {
		if nodes[i].Node == home {
			at = &nodes[i]
		}
	}
	deadline := now.Add(max(moveFromUnknownWithin, waited))
	for i := range nodes {
		n := &nodes[i]
		if !n.known || at != nil && !at.known && n.begins(now).After(deadline) {
			continue
		}
		if best == nil || n.finish.Before(best.finish) {
			best = n
		}
	}
	if best == nil || best.Node == home {
		return "", false
	}
	if at != nil && at.known {
		margin := max(moveMinGain, at.finish.Sub(now)/10)
		if !best.finish.Add(margin).Before(at.finish) {
			return "", false
		}
	}
	return best.Node, true
}

func (n *nodeEstimate) begins(now time.Time) time.Time {
	begin := n.start
	if arrive := now.Add(time.Duration(n.TransferSeconds * float64(time.Second))); arrive.After(begin) {
		begin = arrive
	}
	return begin
}

func instantString(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
