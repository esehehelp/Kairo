package main

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"kairo/internal/orchestration"
	"kairo/internal/store"
)

func renderTask(w io.Writer, project string, t *taskDetail, now time.Time) {
	line := func(label, format string, args ...any) {
		fmt.Fprintf(w, "%-12s %s\n", label+":", fmt.Sprintf(format, args...))
	}
	line("task", "%s", t.Name)
	line("project", "%s  queue: %s  policy: %s", project, t.Queue, t.Policy)
	state := t.State
	if note := taskNote(t.taskStatus); note != "" {
		state += " (" + note + ")"
	}
	line("state", "%s", state)
	if t.CreatedAt != "" || t.UpdatedAt != "" {
		line("declared", "%s  updated: %s", longStamp(&t.CreatedAt), longStamp(&t.UpdatedAt))
	}
	if t.SpecDigest != "" {
		line("digest", "%s", shortDigest(t.SpecDigest))
	}
	if s := t.Spec; s != nil {
		e := s.Execution
		line("argv", "%s", quoteArgv(e.Argv))
		if e.CWD != "" {
			line("cwd", "%s", e.CWD)
		}
		line("policy", "%s  checkpointable: %s  preemptible: %s", s.Policy, yesNo(e.Checkpointable), yesNo(e.Preemptible))
		if times := declaredTimes(e); times != "" {
			line("times", "%s", times)
		}
		if len(e.Executor.Labels) > 0 {
			line("executor", "%s", keyValues(e.Executor.Labels))
		}
		if e.Image != "" {
			line("image", "%s  %s", e.Image, t.Image)
		}
		if r := resourceSummary(e); r != "" {
			line("resources", "%s", r)
		}
		if g := e.Gang; g != nil {
			text := fmt.Sprintf("size %d", g.Size)
			if g.Port != 0 {
				text += fmt.Sprintf(", port %d", g.Port)
			}
			line("gang", "%s", text)
		}
		if len(e.Env) > 0 {
			line("env", "%s", keyValues(e.Env))
		}
		if len(e.Ports) > 0 {
			ports := make([]string, 0, len(e.Ports))
			for _, p := range e.Ports {
				ports = append(ports, fmt.Sprintf("127.0.0.1:%d -> %d", p.Host, p.Container))
			}
			line("ports", "%s (on its node)", strings.Join(ports, ", "))
		}
	}
	if len(t.Dependencies) > 0 {
		line("depends on", "%s", taskRefs(t.Dependencies))
	} else if len(t.DependsOn) > 0 {
		line("depends on", "%s", strings.Join(t.DependsOn, ", "))
	}
	if len(t.Dependents) > 0 {
		line("dependents", "%s", taskRefs(t.Dependents))
	}
	if len(t.Gates) > 0 {
		var parts []string
		for _, g := range t.Gates {
			text := g.Scope + " " + g.State
			if g.State == "closed" && g.ClosedBy != "" {
				text += " by " + g.ClosedBy
			}
			if g.State == "closed" && g.ClosedAt != "" {
				text += " at " + longStamp(&g.ClosedAt)
			}
			parts = append(parts, text)
		}
		line("gates", "%s", strings.Join(parts, ", "))
	}
	if len(t.Executions) == 0 {
		fmt.Fprintln(w, "executions:  none yet")
		return
	}
	for _, e := range t.Executions {
		renderExecution(w, e, now)
	}
}

func renderExecution(w io.Writer, e taskExecution, now time.Time) {
	head := fmt.Sprintf("execution #%d", e.Ordinal)
	if e.Reason != "" {
		head += " (" + e.Reason + ")"
	}
	head += "  " + e.State
	if exit := exitText(e.ExitCode, e.ExitSignal); exit != "" {
		head += "  " + exit
	}
	if e.TerminalCause != nil && *e.TerminalCause != "" {
		head += "  [" + *e.TerminalCause + "]"
	}
	fmt.Fprintln(w, head)
	line := func(label, format string, args ...any) {
		fmt.Fprintf(w, "  %-11s %s\n", label+":", fmt.Sprintf(format, args...))
	}
	line("id", "%s", e.ExecutionID)
	if cp := e.FromCheckpoint; cp != nil {
		line("from", "%s", checkpointText(*cp))
	}
	for _, st := range e.StreamStarts {
		line("stream", "%s", streamStartText(st))
	}
	for _, output := range e.Outputs {
		text := fmt.Sprintf("%s  %s  %s  verified copies: %d", output.ID, output.State, output.Lifecycle, output.Copies)
		if output.ExecutionID != e.ExecutionID {
			text += "  (" + output.ExecutionID + ")"
		}
		line("output", "%s", text)
		for _, copy := range output.Locations {
			fmt.Fprintf(w, "              %s: %s\n", copy.StoreID, copy.Path)
		}
	}
	var times []string
	if e.SubmittedAt != nil {
		times = append(times, "submitted "+longStamp(e.SubmittedAt))
	}
	if start, ok := e.startedAt(); ok {
		times = append(times, "started "+longTime(start))
		if end, ok := e.endedAt(); ok {
			times = append(times, "ended "+longTime(end)+" ("+compactDuration(end.Sub(start))+")")
		} else if e.State != "terminal" {
			times = append(times, "running for "+compactDuration(now.Sub(start)))
		}
	} else if e.TerminalAt != nil {
		times = append(times, "ended "+longStamp(e.TerminalAt))
	}
	if len(times) > 0 {
		line("time", "%s", strings.Join(times, "  "))
	}
	switch {
	case len(e.Attempts) > 0:
		renderAttempt(w, e.Attempts[0])
	case e.AttemptID != nil:
		executor := ""
		if e.ExecutorID != nil {
			executor = *e.ExecutorID
		}
		renderAttempt(w, attemptInfo{ID: *e.AttemptID, ExecutorID: executor, Progress: e.Progress})
	default:
		if p := progressText(e.Progress); p != "" {
			line("progress", "%s", p)
		}
	}
	for _, r := range e.Gang {
		text := fmt.Sprintf("rank %d %s %s", r.Rank, r.ExecutionID, r.State)
		if r.AttemptID != nil {
			text += " " + *r.AttemptID
		}
		if r.NodeID != nil {
			text += " node " + *r.NodeID
		}
		if r.ExecutorID != nil {
			text += " executor " + *r.ExecutorID
		}
		if r.Address != "" {
			text += " at " + r.Address
			if r.VNI != nil {
				text += fmt.Sprintf(" (segment %d)", *r.VNI)
			}
		}
		line("gang", "%s", text)
	}
	for _, reason := range e.Waiting {
		line("waiting", "%s", waitingText(reason))
	}
}

func renderAttempt(w io.Writer, a attemptInfo) {
	line := func(label, format string, args ...any) {
		fmt.Fprintf(w, "  %-11s %s\n", label+":", fmt.Sprintf(format, args...))
	}
	text := a.ID
	if a.State != "" {
		text += " " + a.State
	}
	if a.PID != nil {
		text += fmt.Sprintf(" pid %d", *a.PID)
	}
	if a.NodeID != "" {
		text += " node " + a.NodeID
	}
	if a.ExecutorID != "" {
		text += " executor " + a.ExecutorID
	}
	if exit := exitText(a.ExitCode, a.ExitSignal); exit != "" {
		text += " " + exit
	}
	line("attempt", "%s", text)
	if a.StoppedBy != "" {
		line("stopped by", "%s", a.StoppedBy)
	}
	if a.ServiceAddress != "" && !a.ended() {
		line("address", "%s (the service segment)", a.ServiceAddress)
	}
	if a.LastHeartbeatAt != nil && !a.ended() {
		line("heartbeat", "%s", longStamp(a.LastHeartbeatAt))
	}
	if p := progressText(a.Progress); p != "" {
		line("progress", "%s", p)
	}
	logLine := func(stream string, path *string, size *int64) {
		if path == nil || *path == "" {
			return
		}
		text := *path
		if size != nil {
			text += " (" + byteSize(*size) + ")"
		}
		line(stream, "%s", text)
	}
	logLine("stdout", a.StdoutPath, a.StdoutBytes)
	logLine("stderr", a.StderrPath, a.StderrBytes)
	for _, p := range a.LogProblems {
		line("log issue", "%s", logProblemText(p))
	}
	if a.Energy != nil {
		line("energy", "%s", energyText(*a.Energy))
	}
	if a.RAMPeakBytes != nil {
		line("ram", "peak %s seen (sampled every 15 s)", byteSize(*a.RAMPeakBytes))
	}
	if a.RAMHeldPeak != nil {
		line("ram held", "peak %s anonymous, shared and swapped (file cache not counted; what is held to its declared RAM)", byteSize(*a.RAMHeldPeak))
	}
	if n := len(a.Checkpoints); n > 0 {
		text := checkpointText(a.Checkpoints[n-1])
		dropped := 0
		for _, cp := range a.Checkpoints {
			if cp.DroppedAt != "" {
				dropped++
			}
		}
		switch {
		case n > 1 && dropped > 0:
			text += fmt.Sprintf("  (latest of %d, %d of them dropped)", n, dropped)
		case n > 1:
			text += fmt.Sprintf("  (latest of %d)", n)
		}
		line("checkpoint", "%s", text)
	}
	for _, in := range a.Inputs {
		line("input", "%s", inputText(in))
	}
	for _, st := range a.Streams {
		for _, text := range streamText(st) {
			line("stream", "%s", text)
		}
	}
}

func streamText(st store.AttemptStream) []string {
	s := st.Status
	head := fmt.Sprintf("%s: %d ranks", st.Stream, s.World)
	if s.World == 0 {
		head = st.Stream + ": no rank came yet"
	}
	if t, err := time.Parse(time.RFC3339Nano, st.ObservedAt); err == nil {
		head += ", said " + longTime(t)
	}
	if s.WindowSeconds > 0 {
		head += fmt.Sprintf(" (rates over %.0f s)", s.WindowSeconds)
	}
	if s.Error != "" {
		head += "; failed: " + s.Error
	}
	out := []string{head}
	for _, r := range s.Ranks {
		text := fmt.Sprintf("  rank %d at record %d sub %d", r.Rank, r.Position.Record, r.Position.Sub)
		switch {
		case r.Ended:
			text += ", ended"
		case !r.Taker:
			text += ", no taker"
		}
		text += fmt.Sprintf("; %.0f items/s %s/s; made ahead %d items (%s)", r.ItemsPerSecond, byteSize(int64(r.BytesPerSecond)), r.Queued, byteSize(r.QueuedBytes))
		if s.WindowSeconds > 0 {
			text += fmt.Sprintf("; waited for data %.0f%%", r.StarvedShare*100)
		}
		var reading []string
		for _, at := range r.Reading {
			where := fmt.Sprintf("%s epoch %d", at.Source, at.Epoch)
			if at.File != "" {
				where += " " + at.File
			}
			reading = append(reading, where)
		}
		if len(reading) > 0 {
			text += "; reading " + strings.Join(reading, ", ")
		}
		out = append(out, text)
	}
	if s.Planned > 0 {
		out = append(out, fmt.Sprintf("  planned: %d records taken", s.Planned))
	}
	for _, src := range s.Sources {
		text := fmt.Sprintf("  source %s: epoch %d", src.Source, src.Epoch)
		if src.EpochRecords > 0 {
			text += fmt.Sprintf(", %.3g epochs read of %d records", src.EpochsRead(), src.EpochRecords)
		}
		if src.Given > 0 {
			text += fmt.Sprintf("; %.3g outputs a record", src.Yield())
		}
		if src.Distinct > 0 {
			text += fmt.Sprintf("; ~%d distinct outputs, each given ~%.3g times", src.Distinct, src.TimesGiven())
		}
		if src.PlannedEpochs > 0 {
			text += fmt.Sprintf("; %.3g epochs by the end", src.PlannedEpochs)
		}
		out = append(out, text)
	}
	return out
}

func checkpointText(cp store.CheckpointView) string {
	text := cp.ContinuationRef
	if text == "" {
		text = "(no reference)"
	}
	text += fmt.Sprintf("  %s %s %s", cp.Kind, cp.CommandID, cp.Origin)
	if t, err := time.Parse(time.RFC3339Nano, cp.At); err == nil {
		text += " " + longTime(t)
	}
	switch {
	case cp.Snapshot != nil:
		text += fmt.Sprintf("  snapshot %s (%s, %s)", cp.Snapshot.ObjectID, cp.Snapshot.Name, cp.Snapshot.State)
	case cp.InSnapshotOf != nil:
		text += fmt.Sprintf("  no snapshot of its own (in checkpoint %s's snapshot %s; the output as of this checkpoint is not kept)", cp.InSnapshotOf.CommandID, cp.InSnapshotOf.ObjectID)
	}
	if cp.DroppedAt != "" {
		text += "  dropped"
		if t, err := time.Parse(time.RFC3339Nano, cp.DroppedAt); err == nil {
			text += " " + longTime(t)
		}
		if cp.DropReason != "" {
			text += " (" + cp.DropReason + ")"
		}
	}
	var streams map[string]struct {
		World     int `json:"world"`
		Positions []struct {
			Rank   int   `json:"rank"`
			Record int64 `json:"record"`
			Sub    int64 `json:"sub"`
		} `json:"positions"`
	}
	if len(cp.Streams) == 0 || json.Unmarshal(cp.Streams, &streams) != nil {
		return text
	}
	names := make([]string, 0, len(streams))
	for name := range streams {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		var at []string
		for _, p := range streams[name].Positions {
			at = append(at, fmt.Sprintf("rank %d at record %d sub %d", p.Rank, p.Record, p.Sub))
		}
		text += fmt.Sprintf("; stream %s (world %d): %s", name, streams[name].World, strings.Join(at, ", "))
	}
	return text
}

func streamStartText(st store.StreamStart) string {
	task := st.Task
	if task == "" {
		task = "?"
	}
	text := fmt.Sprintf("%s starts at checkpoint %s of task %s", st.Stream, st.Checkpoint, task)
	if st.Problem != "" {
		return text + ": " + st.Problem
	}
	var at []string
	for _, p := range st.Positions {
		at = append(at, fmt.Sprintf("rank %d at record %d sub %d", p.Rank, p.Record, p.Sub))
	}
	return text + fmt.Sprintf(" (world %d): %s", st.World, strings.Join(at, ", "))
}

func energyText(e store.AttemptEnergy) string {
	var text string
	switch {
	case e.GPUSecondsCovered == 0:
		text = "GPU not measured"
	default:
		text = "GPU " + energyAmount(e.GPUJoules)
	}
	if e.Partial && e.GPUSecondsCovered > 0 {
		text += " (partial)"
	}
	if e.PolicySeconds > 0 {
		text += fmt.Sprintf("; policy %.1f h", e.PolicySeconds/3600)
		if estimated := e.PolicySeconds - e.PolicyUnestimatedSeconds; estimated > 0 {
			text += ", saved ~" + energyAmount(e.PolicySavedJoules) + " (estimate)"
		}
		if e.PolicyUnestimatedSeconds > 0 {
			text += fmt.Sprintf(", %.1f h without a profile to estimate from", e.PolicyUnestimatedSeconds/3600)
		}
	}
	return text
}

func energyAmount(joules float64) string {
	if kWh := joules / 3.6e6; kWh >= 1 || kWh <= -1 {
		return fmt.Sprintf("%.2f kWh", kWh)
	}
	return fmt.Sprintf("%.1f Wh", joules/3600)
}

func logProblemText(p store.LogProblem) string {
	var text string
	switch p.Problem {
	case store.LogSpaceLow:
		text = "log filesystem low on space"
	case store.LogSpaceExhausted:
		text = "log filesystem full, output lost"
	case store.LogForwardFailed:
		text = "not shipped to the daemon"
	default:
		text = p.Problem
	}
	if p.Stream != "" {
		text = p.Stream + " " + text
	}
	if p.Detail != "" {
		text += ": " + p.Detail
	}
	when := shortStamp(&p.FirstSeenAt)
	switch {
	case p.ResolvedAt != nil:
		when += " to " + shortStamp(p.ResolvedAt) + ", caught up"
	case p.LastSeenAt != "" && p.LastSeenAt != p.FirstSeenAt:
		when += ", last " + shortStamp(&p.LastSeenAt)
	}
	return text + " (" + when + ")"
}

func waitingText(reason map[string]any) string {
	rest := map[string]any{}
	for k, v := range reason {
		if k != "detail" {
			rest[k] = v
		}
	}
	switch detail := reason["detail"].(type) {
	case map[string]any:
		for k, v := range detail {
			if _, taken := rest[k]; !taken {
				rest[k] = v
			}
		}
	case nil:
	default:
		rest["detail"] = detail
	}
	text := fmt.Sprint(rest["reason_code"])
	delete(rest, "reason_code")
	if text == "<nil>" || text == "" {
		text = "unknown"
	}
	since := ""
	if created, ok := rest["created_at"].(string); ok {
		since = shortStamp(&created)
		delete(rest, "created_at")
	}
	if scope, ok := rest["scope"].(string); ok && scope != "" && text == "scope_gate_closed" {
		text += ": the " + scope + " is paused"
		delete(rest, "scope")
		if by, ok := rest["closed_by"].(string); ok && by != "" {
			text += " by " + by
			delete(rest, "closed_by")
		}
	}
	for _, key := range []string{"resource_id", "resource", "gpu", "gpu_uuid", "device", "uuid", "scope", "node_id", "executor_id"} {
		if v, ok := rest[key]; ok && v != nil && fmt.Sprint(v) != "" {
			label := ""
			if key == "scope" {
				label = "scope "
			}
			text += " on " + label + plain(v)
			delete(rest, key)
			break
		}
	}
	message := ""
	for _, key := range []string{"message", "detail"} {
		if v, ok := rest[key].(string); ok && v != "" {
			message = v
			delete(rest, key)
			break
		}
	}
	var keys []string
	for k := range rest {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		if rest[k] == nil {
			continue
		}
		parts = append(parts, k+"="+plain(rest[k]))
	}
	if len(parts) > 0 {
		text += " (" + strings.Join(parts, ", ") + ")"
	}
	if message != "" {
		text += ": " + message
	}
	if since != "" && since != "-" {
		text += " (since " + since + ")"
	}
	return text
}

func plain(v any) string {
	if f, ok := v.(float64); ok {
		return number(f)
	}
	return fmt.Sprint(v)
}

func taskRefs(list []store.TaskRef) string {
	var parts []string
	for _, d := range list {
		parts = append(parts, d.Name+" ("+d.State+")")
	}
	return strings.Join(parts, ", ")
}

func keyValues(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + m[k]
	}
	return strings.Join(parts, " ")
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func quoteArgv(argv []string) string {
	parts := make([]string, len(argv))
	for i, a := range argv {
		if a == "" || strings.ContainsAny(a, " \t\"'") {
			parts[i] = strconv.Quote(a)
		} else {
			parts[i] = a
		}
	}
	return strings.Join(parts, " ")
}

func resourceSummary(e orchestration.Execution) string {
	var parts []string
	for _, x := range e.Exclusive {
		text := fmt.Sprintf("%s x%d", x.Kind, x.Count)
		if x.SameNode {
			text += " same node"
		}
		if x.MinTotalMemoryBytes > 0 {
			text += " >=" + byteSize(x.MinTotalMemoryBytes)
		}
		parts = append(parts, text)
	}
	c := e.Capacity
	for _, d := range c.Disks {
		parts = append(parts, "disk "+d.Filesystem+" "+byteSize(d.ReserveBytes))
	}
	return strings.Join(parts, "; ")
}

func inputText(in store.AttemptInput) string {
	text := in.Name + ":"
	if in.Object != "" {
		text += " " + in.Object
	}
	if in.Path != "" {
		text += " at " + in.Path
	}
	if in.MadeAgainAs != "" {
		text += " (the copy from before it was made again as " + in.MadeAgainAs + ")"
	}
	if in.Problem != "" {
		text += " (" + in.Problem + ")"
	}
	return text
}
