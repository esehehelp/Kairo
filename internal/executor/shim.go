package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"kairo/internal/config"
	"kairo/internal/processidentity"
	"kairo/internal/store"
)

const shimArg = "__kairo-shim"

const (
	shimNoGoAhead   = 125
	shimNotConfined = 126
	shimNotStarted  = 127
)

type shimExit struct {
	ExitCode int    `json:"exit_code"`
	Signal   string `json:"signal,omitempty"`
}

func signalExit(sig syscall.Signal) shimExit {
	return shimExit{ExitCode: 128 + int(sig), Signal: signalName(sig)}
}

func processExit(state *os.ProcessState) shimExit {
	if ws, ok := state.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return signalExit(ws.Signal())
	}
	return shimExit{ExitCode: state.ExitCode()}
}

func runShim(args []string) {
	if len(args) < 2 || args[1] != shimArg {
		return
	}
	os.Exit(shim(args[2:], os.Stdin))
}

func shim(args []string, goAhead io.Reader) int {
	stop := make(chan os.Signal, 8)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	go func() {
		for range stop {
		}
	}()
	var exitFile string
	i := 0
	for ; i < len(args); i++ {
		if args[i] == "--" {
			i++
			break
		}
		if i+1 >= len(args) {
			break
		}
		switch args[i] {
		case "--exit":
			exitFile = args[i+1]
		default:
			fmt.Fprintf(os.Stderr, "kairo shim: unknown argument %q\n", args[i])
			return shimNotStarted
		}
		i++
	}
	command := args[i:]
	if exitFile == "" || len(command) < 2 {
		fmt.Fprintln(os.Stderr, "kairo shim: usage: --exit FILE -- PATH ARGV0 ARGV...")
		return shimNotStarted
	}
	var b [1]byte
	if n, _ := io.ReadFull(goAhead, b[:]); n != 1 {
		return shimNoGoAhead
	}
	cmd := &exec.Cmd{Path: command[0], Args: command[1:], Stdout: os.Stdout, Stderr: os.Stderr}
	err := cmd.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "kairo shim: start:", err)
		return writeShimExit(exitFile, shimNotStarted)
	}
	_ = cmd.Wait()
	return writeShimEnd(exitFile, processExit(cmd.ProcessState))
}

const exitLimit = 4096

var exitWriteFor = 10 * time.Minute

func writeShimExit(path string, code int) int {
	return writeShimEnd(path, shimExit{ExitCode: code})
}

func writeShimEnd(path string, end shimExit) int {
	deadline := time.Now().Add(exitWriteFor)
	for wait := 100 * time.Millisecond; ; wait = min(2*wait, 10*time.Second) {
		err := writeExitOnce(path, end)
		if err == nil {
			return end.ExitCode
		}
		if !time.Now().Before(deadline) {
			fmt.Fprintln(os.Stderr, "kairo shim: exit not written, given up:", err)
			return end.ExitCode
		}
		fmt.Fprintln(os.Stderr, "kairo shim: exit not written yet, tried again:", err)
		time.Sleep(wait)
	}
}

func writeExitOnce(path string, end shimExit) error {
	body, _ := json.Marshal(end)
	tmp := path + ".tmp"
	_ = os.Remove(tmp)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(body)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

type AttemptRecord struct {
	AttemptID  string  `json:"attempt_id"`
	ExecutorID string  `json:"executor_id"`
	LeaseID    string  `json:"lease_id"`
	Epoch      int64   `json:"epoch"`
	RunID      string  `json:"run_id,omitempty"`
	PID        int     `json:"pid"`
	Identity   string  `json:"process_identity"`
	Job        string  `json:"job,omitempty"`
	Cache      *string `json:"cache,omitempty"`
	Kind       string  `json:"kind,omitempty"`
	NodeID     string  `json:"node_id,omitempty"`
}

func recordsDir(logDir string) string { return filepath.Join(logDir, "running") }

func recordPath(logDir, attemptID string) string {
	return filepath.Join(recordsDir(logDir), attemptID+".json")
}

func exitPath(logDir, attemptID string) string {
	return filepath.Join(recordsDir(logDir), attemptID+".exit")
}

func writeRecord(logDir string, r AttemptRecord) error {
	if err := os.MkdirAll(recordsDir(logDir), 0o755); err != nil {
		return err
	}
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	path := recordPath(logDir, r.AttemptID)
	if err = os.WriteFile(path+".tmp", body, 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func forgetRecord(logDir, attemptID string) {
	for _, p := range []string{recordPath(logDir, attemptID), exitPath(logDir, attemptID), exitPath(logDir, attemptID) + ".tmp"} {
		_ = os.Remove(p)
	}
}

func readExit(logDir, attemptID string) (int, bool) {
	return readExitFile(exitPath(logDir, attemptID))
}

func readExitFile(path string) (int, bool) {
	e, ok := readExitRecord(path)
	return e.ExitCode, ok
}

func readExitRecord(path string) (shimExit, bool) {
	body, err := readRegular(path, exitLimit)
	if err != nil {
		return shimExit{}, false
	}
	var e shimExit
	if json.Unmarshal(body, &e) != nil {
		return shimExit{}, false
	}
	return e, true
}

func (e *Local) exitSignal(attemptID string, exit int) string {
	for _, path := range []string{exitPath(e.LogDir, attemptID), filepath.Join(e.containerDir(attemptID), "run", "exit")} {
		if end, ok := readExitRecord(path); ok && end.Signal != "" && end.ExitCode == exit {
			return end.Signal
		}
	}
	return ""
}

func AdoptableAttempts(logDir string, executors map[string]bool, logger *slog.Logger) []AttemptRecord {
	out, _, _ := AdoptableAndLost(logDir, executors, logger)
	return out
}

func AdoptableAndLost(logDir string, executors map[string]bool, logger *slog.Logger) ([]AttemptRecord, []AttemptRecord, []AttemptRecord) {
	paths, _ := filepath.Glob(filepath.Join(recordsDir(logDir), "*.json"))
	var out, lost, removed []AttemptRecord
	for _, path := range paths {
		body, err := os.ReadFile(path)
		var r AttemptRecord
		if err != nil || json.Unmarshal(body, &r) != nil || r.AttemptID == "" || filepath.Base(path) != r.AttemptID+".json" {
			logger.Warn("attempt record unreadable; removed", "path", path, "error", err)
			_ = os.Remove(path)
			continue
		}
		if !executors[r.ExecutorID] {
			removed = append(removed, r)
			continue
		}
		if _, exited := readExit(logDir, r.AttemptID); exited {
			out = append(out, r)
			continue
		}
		liveness, err := processidentity.HostProcessLiveness(r.PID, r.Identity)
		if liveness == processidentity.LivenessAbsent {
			logger.Warn("attempt's shim is gone without its exit: not adopted (lost)", "attempt_id", r.AttemptID, "pid", r.PID)
			lost = append(lost, r)
			continue
		}
		if err != nil {
			logger.Warn("attempt's shim liveness unknown; adopting it", "attempt_id", r.AttemptID, "error", err)
		}
		out = append(out, r)
	}
	return out, lost, removed
}

var containerKinds = []string{config.KindIncus, config.KindWSLC}

func StopRemoved(ctx context.Context, st Coordinator, logDir string, logger *slog.Logger, records []AttemptRecord, nodeID string, nodeExecutors, nodeAttempts []string) {
	stoppers := map[[2]string]*Local{}
	for _, r := range records {
		if r.NodeID != "" && r.NodeID != nodeID {
			logger.Warn("attempt record of an executor no longer in this agent's config, launched on another node: left alone", "attempt_id", r.AttemptID, "executor_id", r.ExecutorID, "node_id", r.NodeID)
			continue
		}
		if !slices.Contains(nodeExecutors, r.ExecutorID) {
			logger.Warn("attempt record of an executor no longer in this agent's config, which the daemon does not have on this node: left alone", "attempt_id", r.AttemptID, "executor_id", r.ExecutorID)
			continue
		}
		if r.NodeID == "" && !slices.Contains(nodeAttempts, r.AttemptID) {
			logger.Warn("attempt record of an executor no longer in this agent's config, naming no node, which the daemon does not have as a lost attempt of this node: left alone", "attempt_id", r.AttemptID, "executor_id", r.ExecutorID)
			continue
		}
		if r.Kind != "" {
			if rt, ok := runtimeFor(r.Kind); !ok || rt == nil || !runtimePresent(r.Kind) {
				logger.Warn("attempt record of an executor no longer in this agent's config, whose runtime cannot be looked into here: left alone until it can", "attempt_id", r.AttemptID, "executor_id", r.ExecutorID, "kind", r.Kind)
				continue
			}
		}
		key := [2]string{r.ExecutorID, r.Kind}
		e := stoppers[key]
		if e == nil {
			e = NewLocal(r.ExecutorID, st, logDir, logger)
			e.Kind, e.anyKind, e.runKinds = r.Kind, true, containerKinds
			if r.Kind != "" {
				e.runKinds = []string{r.Kind}
			}
			stoppers[key] = e
		}
		logger.Warn("attempt of an executor disabled or no longer in this agent's config: its processes are stopped", "attempt_id", r.AttemptID, "executor_id", r.ExecutorID, "kind", r.Kind, "pid", r.PID)
		e.queueStop(r)
	}
	for _, e := range stoppers {
		go e.retryStopsUntilDone(ctx)
	}
}

func (e *Local) retryStopsUntilDone(ctx context.Context) {
	tick := time.NewTicker(unkeptStopRetry)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		e.retryStops()
		e.mu.Lock()
		left := len(e.stopping)
		e.mu.Unlock()
		if left == 0 {
			return
		}
	}
}

var absentConfirmTimeout = 30 * time.Second

func ConfirmAbsent(ctx context.Context, kinds map[string]string, lost []AttemptRecord, logger *slog.Logger) []store.AbsentAttempt {
	ctx, stop := context.WithTimeout(ctx, absentConfirmTimeout)
	defer stop()
	byKind := map[string][]AttemptRecord{}
	for _, r := range lost {
		byKind[kinds[r.ExecutorID]] = append(byKind[kinds[r.ExecutorID]], r)
	}
	var out []store.AbsentAttempt
	for kind, records := range byKind {
		rt, ok := runtimeFor(kind)
		if !ok || rt == nil {
			for _, r := range records {
				if gone, err := hostTreeGone(ctx, r); gone {
					out = append(out, store.AbsentAttempt{AttemptID: r.AttemptID, ExecutorID: r.ExecutorID})
				} else {
					logger.Warn("lost attempt's processes not found gone: its absence not reported", "attempt_id", r.AttemptID, "error", err)
				}
			}
			continue
		}
		ctx, cancel := context.WithCancel(ctx)
		list, err := rt.containers(ctx)
		if err != nil {
			cancel()
			logger.Warn("lost attempts' containers not listed: their absence not reported", "kind", kind, "error", err)
			continue
		}
		removed := false
		for _, r := range records {
			for _, c := range list {
				if c.attempt != r.AttemptID {
					continue
				}
				if err := rt.remove(ctx, c.handle); err != nil {
					logger.Warn("lost attempt's container not removed: its absence not reported", "attempt_id", r.AttemptID, "container", c.handle, "error", err)
				}
				removed = true
			}
		}
		if removed {
			if list, err = rt.containers(ctx); err != nil {
				cancel()
				logger.Warn("lost attempts' containers not listed again: their absence not reported", "kind", kind, "error", err)
				continue
			}
		}
		cancel()
		for _, r := range records {
			there := false
			for _, c := range list {
				there = there || c.attempt == r.AttemptID
			}
			if !there {
				out = append(out, store.AbsentAttempt{AttemptID: r.AttemptID, ExecutorID: r.ExecutorID})
			}
		}
	}
	return out
}

func Adopted(records []AttemptRecord) []store.AdoptedAttempt {
	out := make([]store.AdoptedAttempt, len(records))
	for i, r := range records {
		out[i] = store.AdoptedAttempt{AttemptID: r.AttemptID, ExecutorID: r.ExecutorID, PID: r.PID, ProcessIdentity: r.Identity}
	}
	return out
}

var adoptPoll = time.Second

var (
	unkeptStopWait  = 2 * time.Minute
	unkeptStopRetry = time.Minute
)

type stopping struct {
	record   AttemptRecord
	running  bool
	retryAt  time.Time
	failures int
}

func (e *Local) StopLost(records []AttemptRecord, absent []store.AbsentAttempt) {
	told := map[string]bool{}
	for _, a := range absent {
		told[a.AttemptID] = true
	}
	for _, r := range records {
		if r.ExecutorID == e.ID && !told[r.AttemptID] {
			e.Logger.Warn("lost attempt's processes still there: they are stopped", "attempt_id", r.AttemptID)
			e.queueStop(r)
		}
	}
}

func (e *Local) queueStop(r AttemptRecord) {
	e.mu.Lock()
	if e.stopping == nil {
		e.stopping = map[string]*stopping{}
	}
	s := e.stopping[r.AttemptID]
	if s == nil {
		s = &stopping{record: r}
		e.stopping[r.AttemptID] = s
	}
	start := !s.running
	s.running = true
	e.mu.Unlock()
	if start {
		go e.stopUnkept(r)
	}
}

func (e *Local) retryStops() {
	now := time.Now()
	e.mu.Lock()
	var due []AttemptRecord
	for _, s := range e.stopping {
		if !s.running && !now.Before(s.retryAt) {
			due = append(due, s.record)
		}
	}
	e.mu.Unlock()
	for _, r := range due {
		e.queueStop(r)
	}
}

func (e *Local) stopEnded(attemptID string, stopped bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if stopped {
		delete(e.stopping, attemptID)
		return
	}
	if s := e.stopping[attemptID]; s != nil {
		s.failures++
		s.running, s.retryAt = false, time.Now().Add(unkeptStopRetry*time.Duration(min(1<<min(s.failures-1, 5), 30)))
	}
}

func (e *Local) stopFailures(attemptID string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	if s := e.stopping[attemptID]; s != nil {
		return s.failures
	}
	return 0
}

func ForgetAbsent(logDir string, absent []store.AbsentAttempt) {
	for _, a := range absent {
		forgetRecord(logDir, a.AttemptID)
	}
}

func recordTree(r AttemptRecord) processTree {
	t := processTree{attemptID: r.AttemptID, identity: r.Identity, group: r.PID}
	if liveness, _ := processidentity.HostProcessLiveness(r.PID, r.Identity); liveness == processidentity.LivenessAlive {
		t.pid = r.PID
	}
	if tree, err := openTree(r.Job); err == nil {
		t.handle = tree
	}
	return t
}

func hostTreeGone(ctx context.Context, r AttemptRecord) (bool, error) {
	t := recordTree(r)
	defer t.handle.close()
	alive, err := (&Local{}).launcherTreeAlive(ctx, t)
	return err == nil && !alive, err
}

func (e *Local) stopUnkept(r AttemptRecord) {
	t := recordTree(r)
	defer t.handle.close()
	ctx, cancel := context.WithTimeout(context.Background(), unkeptStopWait)
	defer cancel()
	for {
		alive, err := e.treeAlive(ctx, t)
		if err == nil && !alive {
			break
		}
		if ctx.Err() != nil {
			if n := e.stopFailures(r.AttemptID); n == 0 || n%10 == 0 {
				e.Logger.Warn("attempt not adopted by the daemon, or lost, still runs after its kill: tried again", "attempt_id", r.AttemptID, "failures", n+1, "error", err)
			}
			e.stopEnded(r.AttemptID, false)
			return
		}
		_ = e.killTree(ctx, t)
		select {
		case <-ctx.Done():
		case <-time.After(adoptPoll):
		}
	}
	report, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	if err := e.Store.ReportAttemptsAbsent(report, e.ID, []store.AbsentAttempt{{AttemptID: r.AttemptID, ExecutorID: e.ID}}); err != nil {
		if n := e.stopFailures(r.AttemptID); n == 0 || n%10 == 0 {
			e.Logger.Warn("attempt not adopted by the daemon, or lost, stopped; its absence not told: tried again", "attempt_id", r.AttemptID, "failures", n+1, "error", err)
		}
		e.stopEnded(r.AttemptID, false)
		return
	}
	forgetRecord(e.LogDir, r.AttemptID)
	e.stopEnded(r.AttemptID, true)
	e.Logger.Info("attempt not adopted by the daemon, or lost, stopped and its absence told", "attempt_id", r.AttemptID)
}

func (e *Local) Adopt(records []AttemptRecord, adopted []string) {
	kept := map[string]bool{}
	for _, id := range adopted {
		kept[id] = true
	}
	for _, r := range records {
		if r.ExecutorID != e.ID {
			continue
		}
		if !kept[r.AttemptID] {
			e.Logger.Warn("attempt not adopted by the daemon: its processes are stopped", "attempt_id", r.AttemptID)
			e.queueStop(r)
			continue
		}
		tree, err := openTree(r.Job)
		if err != nil {
			e.Logger.Warn("adopted attempt's job object not opened; its tree is found by its process group and environment", "attempt_id", r.AttemptID, "error", err)
		}
		e.mu.Lock()
		e.running[r.AttemptID] = r.PID
		e.adoptCacheUseLocked(r)
		if tree != nil {
			if e.trees == nil {
				e.trees = map[string]*treeHandle{}
			}
			e.trees[r.AttemptID] = tree
		}
		if r.RunID != "" {
			if e.outputRuns == nil {
				e.outputRuns = map[string]string{}
			}
			e.outputRuns[r.AttemptID] = r.RunID
		}
		e.mu.Unlock()
		e.trackUsage(r.AttemptID, r.PID, r.Identity)
		e.Logger.Info("adopted attempt", "attempt_id", r.AttemptID, "pid", r.PID)
		go e.watchAdopted(r)
	}
}

func (e *Local) watchAdopted(r AttemptRecord) {
	var warned bool
	for {
		liveness, err := processidentity.HostProcessLiveness(r.PID, r.Identity)
		if liveness == processidentity.LivenessAbsent {
			break
		}
		if err != nil && !warned {
			e.Logger.Warn("adopted attempt's shim liveness unknown; still watching", "attempt_id", r.AttemptID, "error", err)
			warned = true
		}
		time.Sleep(adoptPoll)
	}
	exit, ok := readExit(e.LogDir, r.AttemptID)
	if !ok {
		e.Logger.Warn("adopted attempt's shim exited without writing its exit; recorded as killed", "attempt_id", r.AttemptID)
		exit = -1
	}
	e.finishAttempt(r, exit, nil)
}

func shimCommand(cmd *exec.Cmd, exitFile string) (shim *exec.Cmd, goAhead *os.File, err error) {
	self, err := os.Executable()
	if err != nil {
		return nil, nil, err
	}
	args := []string{self, shimArg, "--exit", exitFile}
	args = append(append(args, "--", cmd.Path), cmd.Args...)
	r, w, err := os.Pipe()
	if err != nil {
		return nil, nil, err
	}
	shim = &exec.Cmd{Path: self, Args: args, Env: cmd.Env, Dir: cmd.Dir, Stdin: r, SysProcAttr: cmd.SysProcAttr}
	return shim, w, nil
}

func sendGoAhead(w *os.File) error {
	_, err := w.Write([]byte{1})
	return errors.Join(err, w.Close())
}
