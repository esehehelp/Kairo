package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"kairo/internal/config"
	"kairo/internal/datainput"
	"kairo/internal/envspec"
	"kairo/internal/processidentity"
	"kairo/internal/provider"
	"kairo/internal/store"
)

type Local struct {
	ID                  string
	Store               Coordinator
	LogDir              string
	APIURL              string
	APICA               string
	Interval            time.Duration
	Logger              *slog.Logger
	NodeID              string
	Kind                string
	Attributes          map[string]string
	ObserveOnly         bool
	ObservationInterval time.Duration
	ProviderCallTimeout time.Duration
	StallThreshold      time.Duration
	Providers           map[string]provider.Provider
	lastObservation     time.Time
	progress            progressMarks
	stopping            map[string]*stopping
	anyKind             bool
	runKinds            []string
	engineWaited        bool
	Segments            func(ctx context.Context, seg store.FabricSegment) (string, error)
	ServesNames         func(address string) bool
	Secrets             map[string]string

	HFTokenFile string

	MinLogFreeBytes  int64
	LogCheckInterval time.Duration
	FreeSpace        func(dir string) (int64, error)
	FlushLogs        func(ctx context.Context, attemptID string) error
	lastLogCheck     time.Time
	freeSpaceStuck   bool
	logProblems      map[string]map[string]bool

	mu       sync.Mutex
	engineMu sync.Mutex
	sw       *storeWorker
	swOnce   sync.Once
	running  map[string]int

	pendingGang map[string]pendingGangRank
	bringing    map[string]*sourcesBring

	pendingCleanups        map[string]pendingCleanup
	lastUnlaunchedSweep    time.Time
	unlaunchedSweepFailing bool
	leftovers              map[string]processTree
	RetryDelay             time.Duration

	terminating     map[string]time.Time
	leftReported    map[string]time.Time
	exitedLeftovers map[string]leftover

	scratch       map[string]string
	outputs       map[string]string
	outputRuns    map[string]string
	caches        map[string]string
	cacheUsers    map[string]map[string]bool
	cacheUnsure   map[string]bool
	observeApart  bool
	panics        panicLog
	unowned       map[string]map[string]bool
	attemptStores map[string]string
	cacheMu       sync.Mutex

	PackClient *http.Client

	trees              map[string]*treeHandle
	forceChecked       map[string]time.Time
	forceKilled        map[string]bool
	forceOrdersFailing bool

	launchFailures    int
	launchFailedBy    map[string]bool
	launchPause       time.Duration
	launchBreakUntil  time.Time
	blockedWhy        string
	observeRetry      backoffs
	quiesceRetry      backoffs
	terminationKilled map[string]time.Time

	usage        map[string]*usageState
	usageRunning bool
	usageSampled time.Time
	usageSampler func(context.Context, []usageTarget) map[string]usageSample

	engine *wslcEngine
	incus  *incusEngine
	health engineHealth

	step        string
	stepStart   time.Time
	stepStalled bool
}

type pendingGangRank struct {
	reservation *store.Reservation
	prepared    []store.ResourceInstance
}

func NewLocal(id string, st Coordinator, logDir string, logger *slog.Logger) *Local {
	return &Local{
		ID: id, Store: st, LogDir: logDir, Interval: 250 * time.Millisecond,
		Logger: logger, running: make(map[string]int),
	}
}

func (e *Local) Run(ctx context.Context) error {
	if e.Logger == nil {
		e.Logger = slog.Default()
	}
	if err := os.MkdirAll(e.LogDir, 0o755); err != nil {
		return err
	}
	e.markProgress("")
	go e.guarded(ctx, "watch-steps", e.watchSteps)
	go e.guarded(ctx, "engine", e.maintainEngine)
	e.observeApart = len(e.Providers) != 0
	for providerID := range e.Providers {
		e.markProgress(providerID)
	}
	for providerID, p := range e.Providers {
		go e.guarded(ctx, "observe:"+providerID, func(ctx context.Context) { e.observeLoop(ctx, providerID, p) })
	}
	ticker := time.NewTicker(e.Interval)
	defer ticker.Stop()
	for {
		var err error
		e.engineWaited = false
		e.runGuarded(ctx, "tick", func(ctx context.Context) { err = e.tick(ctx) })
		if !e.engineWaited {
			e.markProgress("")
		}
		if err != nil && ctx.Err() == nil {
			e.Logger.Error("executor tick failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (e *Local) tick(ctx context.Context) error {
	if !e.observeApart && time.Since(e.lastObservation) >= e.observationInterval() {
		e.observeProviders(ctx)
		e.lastObservation = time.Now()
	}
	if e.ObserveOnly {
		return nil
	}
	e.sampleUsage(ctx)
	if err := e.inStep("quiescence", func() error { return e.reconcileQuiescence(ctx) }); err != nil {
		e.Logger.Warn("quiescence candidates not listed", "executor_id", e.ID, "error", err)
	}
	if err := e.inStep("quarantine", func() error { return e.carryOutQuarantineTerminations(ctx) }); err != nil {
		e.Logger.Warn("quarantine terminations not carried out", "executor_id", e.ID, "error", err)
	}
	e.beginStep("force-stops")
	e.carryOutForceStops(ctx)
	e.endStep()
	e.beginStep("log-space")
	e.watchLogSpace(ctx)
	e.endStep()
	e.beginStep("cleanup-retry")
	e.retryCleanups(ctx)
	e.sweepUnlaunched(ctx)
	e.endStep()
	e.beginStep("stores")
	e.storeWork().refreshStores(ctx)
	e.storeWork().keepRawCaches()
	e.storeWork().reportStores()
	e.storeWork().settleScratch()
	e.storeWork().makePacks()
	e.storeWork().makeCopies()
	e.storeWork().makeFetches()
	e.storeWork().makeDeletions()
	e.storeWork().makeEvictions()
	e.storeWork().makeScrubs()
	e.storeWork().makeInventories()
	e.storeWork().makeSourceCleanups()
	if s, ok := e.backend().(instanceSweeper); ok {
		e.storeWork().startRound(&e.storeWork().containerSweeps, containerSweepInterval, containerSweepTimeout, s.sweep)
	}
	e.endStep()
	if !e.engineMu.TryLock() {
		e.engineWaited = true
		return nil
	}
	defer e.engineMu.Unlock()
	e.beginStep("launch-brought")
	e.launchBrought(ctx)
	e.endStep()
	if err := e.inStep("gang-retry", func() error { return e.retryPendingGangRanks(ctx) }); err != nil {
		return err
	}
	if e.engineFails() || e.reservingBlocked() {
		return nil
	}
	for {
		reservation, err := e.reserveNext(ctx)
		if err != nil || reservation == nil {
			return err
		}
		again, err := e.prepareReservation(ctx, reservation)
		if err != nil || !again {
			return err
		}
	}
}

const (
	observeRetryMost = time.Minute
	quiesceRetryFrom = time.Second
	quiesceRetryMost = time.Minute
)

func (e *Local) observeProviders(ctx context.Context) {
	if e.observeRetry == nil {
		e.observeRetry = backoffs{}
	}
	for providerID, p := range e.Providers {
		e.beginStep("observe:" + providerID)
		e.observeOne(ctx, providerID, p, e.observeRetry)
		e.endStep()
	}
}

func (e *Local) observeLoop(ctx context.Context, providerID string, p provider.Provider) {
	retry := backoffs{}
	for {
		e.observeOne(ctx, providerID, p, retry)
		e.markProgress(providerID)
		select {
		case <-ctx.Done():
			return
		case <-time.After(e.observationInterval()):
		}
	}
}

func (e *Local) observationInterval() time.Duration {
	if e.ObservationInterval > 0 {
		return e.ObservationInterval
	}
	return 5 * time.Second
}

func (e *Local) observeOne(ctx context.Context, providerID string, p provider.Provider, retry backoffs) {
	if retry.waiting(providerID, time.Now()) {
		return
	}
	began := time.Now()
	snap, err := providerCall(ctx, e, providerID, p.Observe)
	observed := time.Since(began)
	if err == nil {
		if err = e.Store.ApplyObservationBatch(ctx, providerID, snap.Resources, snap.Observations, snap.Claims); err != nil {
			err = fmt.Errorf("observation not applied: %w", err)
		}
	}
	if took := time.Since(began); took > 2*e.observationInterval() {
		e.Logger.Info("provider observation slow", "executor_id", e.ID, "provider_id", providerID, "observe_seconds", observed.Seconds(), "apply_seconds", (took - observed).Seconds())
	}
	if err != nil {
		delay := retry.failed(providerID, time.Now(), e.observationInterval(), observeRetryMost)
		e.Logger.Warn("provider observation failed", "provider_id", providerID, "error", err, "retry_seconds", delay.Seconds())
		return
	}
	retry.ok(providerID)
}

func (e *Local) reserveNext(ctx context.Context) (*store.Reservation, error) {
	e.beginStep("reserve-next")
	defer e.endStep()
	return e.Store.ReserveNext(ctx, e.ID)
}

func (e *Local) prepareReservation(ctx context.Context, reservation *store.Reservation) (bool, error) {
	e.beginStep("prepare")
	defer e.endStep()
	prepared := make([]store.ResourceInstance, 0, len(reservation.Resources))
	prepareErr := error(nil)
	refreshed := map[string]bool{}
	for _, resource := range reservation.Resources {
		p := e.Providers[resource.ProviderID]
		if p == nil {
			prepareErr = fmt.Errorf("provider %s is unavailable", resource.ProviderID)
			break
		}
		if !refreshed[resource.ProviderID] {
			snap, err := providerCall(ctx, e, resource.ProviderID, p.Observe)
			if err != nil {
				prepareErr = err
				break
			}
			if err = e.Store.ApplyObservationBatch(ctx, resource.ProviderID, snap.Resources, snap.Observations, snap.Claims); err != nil {
				prepareErr = err
				break
			}
			refreshed[resource.ProviderID] = true
		}
		prepared = append(prepared, resource)
		if err := providerAction(ctx, e, resource.ProviderID, func(ctx context.Context) error { return p.Prepare(ctx, resource) }); err != nil {
			prepareErr = err
			break
		}
	}
	if prepareErr == nil {
		prepareErr = e.Store.ValidateReservation(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch)
	}
	if prepareErr != nil {
		e.Logger.Warn("lease prepare failed", "lease_id", reservation.Lease.ID, "error", prepareErr)
		e.abandonReservation(reservation.Lease, prepared, prepareErr.Error(), "", nil)
		return false, nil
	}
	if err := e.Store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		e.Logger.Warn("lease not marked prepared", "lease_id", reservation.Lease.ID, "error", err)
		e.abandonReservation(reservation.Lease, prepared, err.Error(), "", nil)
		return false, nil
	}
	launch, err := e.authorize(ctx, reservation)
	if errors.Is(err, store.ErrGangNotReady) {
		e.holdGangRank(reservation, prepared)
		return true, nil
	}
	if err != nil {
		e.Logger.Warn("launch not authorized", "lease_id", reservation.Lease.ID, "error", err)
		e.abandonReservation(reservation.Lease, prepared, err.Error(), "", nil)
		return false, nil
	}
	e.launchOnceBrought(ctx, reservation, launch)
	return true, nil
}

const defaultStallThreshold = 30 * time.Second

type progressMarks struct {
	mu       sync.Mutex
	tick     time.Time
	observed map[string]time.Time
}

func (e *Local) markProgress(providerID string) {
	e.progress.mu.Lock()
	defer e.progress.mu.Unlock()
	if providerID == "" {
		e.progress.tick = time.Now()
		return
	}
	if e.progress.observed == nil {
		e.progress.observed = map[string]time.Time{}
	}
	e.progress.observed[providerID] = time.Now()
}

func (e *Local) LastProgress() time.Time {
	e.progress.mu.Lock()
	defer e.progress.mu.Unlock()
	oldest := e.progress.tick
	if oldest.IsZero() {
		oldest = time.Now()
	}
	for _, at := range e.progress.observed {
		if at.Before(oldest) {
			oldest = at
		}
	}
	return oldest
}

const defaultProviderCallTimeout = 45 * time.Second

func (e *Local) beginStep(step string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.step, e.stepStart, e.stepStalled = step, time.Now(), false
}

func (e *Local) endStep() {
	e.mu.Lock()
	step, age, stalled := e.step, time.Since(e.stepStart), e.stepStalled
	e.step, e.stepStalled = "", false
	e.mu.Unlock()
	if stalled {
		e.Logger.Info("executor step resumed", "executor_id", e.ID, "step", step, "age_seconds", age.Seconds())
	}
}

func (e *Local) inStep(step string, fn func() error) error {
	e.beginStep(step)
	defer e.endStep()
	return fn()
}

func (e *Local) watchSteps(ctx context.Context) {
	threshold := e.StallThreshold
	if threshold == 0 {
		threshold = defaultStallThreshold
	}
	ticker := time.NewTicker(max(min(time.Second, threshold/4), time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		e.mu.Lock()
		step, age := e.step, time.Since(e.stepStart)
		stalled := step != "" && !e.stepStalled && age >= threshold
		if stalled {
			e.stepStalled = true
		}
		e.mu.Unlock()
		if stalled {
			e.Logger.Warn("executor step stalled", "executor_id", e.ID, "step", step, "age_seconds", age.Seconds())
		}
	}
}

var (
	abandonedMu    sync.Mutex
	abandonedCalls = map[string]*int{}
)

func providerCall[T any](ctx context.Context, e *Local, providerID string, call func(context.Context) (T, error)) (T, error) {
	var zero T
	timeout := e.ProviderCallTimeout
	if timeout == 0 {
		timeout = defaultProviderCallTimeout
	}
	abandonedMu.Lock()
	stuck := abandonedCalls[providerID] != nil
	abandonedMu.Unlock()
	if stuck {
		return zero, fmt.Errorf("provider %s: an earlier call timed out and has not returned", providerID)
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	type result struct {
		value T
		err   error
	}
	token := new(int)
	done := make(chan result, 1)
	go func() {
		var value T
		var err error
		func() {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("provider %s: the call panicked: %v", providerID, r)
				}
			}()
			value, err = call(callCtx)
		}()
		abandonedMu.Lock()
		if abandonedCalls[providerID] == token {
			delete(abandonedCalls, providerID)
		}
		done <- result{value, err}
		abandonedMu.Unlock()
	}()
	select {
	case r := <-done:
		return r.value, r.err
	case <-callCtx.Done():
		abandonedMu.Lock()
		defer abandonedMu.Unlock()
		select {
		case r := <-done:
			return r.value, r.err
		default:
		}
		abandonedCalls[providerID] = token
		return zero, fmt.Errorf("provider %s: call did not return: %w", providerID, callCtx.Err())
	}
}

func providerAction(ctx context.Context, e *Local, providerID string, action func(context.Context) error) error {
	_, err := providerCall(ctx, e, providerID, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, action(ctx)
	})
	return err
}

func (e *Local) launchAuthorized(launch *store.Launch) {
	if err := e.start(launch); err != nil {
		e.launchNotStarted(launch, err)
		return
	}
	e.mu.Lock()
	e.launchFailures, e.launchPause, e.launchFailedBy = 0, 0, nil
	e.mu.Unlock()
}

func (e *Local) launchNotStarted(launch *store.Launch, err error) {
	calledOff := errors.Is(err, store.ErrLaunchRevoked) || errors.Is(err, store.ErrGateClosed)
	if calledOff {
		e.Logger.Info("launch called off", "attempt_id", launch.Attempt.ID, "reason", err)
	} else {
		e.Logger.Error("attempt launch failed", "attempt_id", launch.Attempt.ID, "error", err)
	}
	e.abandonReservation(launch.Lease, launch.Resources, "launch failed before activation: "+err.Error(), launch.Attempt.ID, e.takeLeftover(launch.Attempt.ID))
	if !calledOff {
		e.launchFailed(launchKey(launch), err)
	}
}

func (e *Local) holdGangRank(reservation *store.Reservation, prepared []store.ResourceInstance) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pendingGang == nil {
		e.pendingGang = map[string]pendingGangRank{}
	}
	e.pendingGang[reservation.Lease.ID] = pendingGangRank{reservation: reservation, prepared: prepared}
	e.Logger.Info("gang rank prepared; waiting for the other ranks", "lease_id", reservation.Lease.ID, "gang", reservation.Gang)
}

func (e *Local) retryPendingGangRanks(ctx context.Context) error {
	e.mu.Lock()
	pending := make([]pendingGangRank, 0, len(e.pendingGang))
	for _, p := range e.pendingGang {
		pending = append(pending, p)
	}
	e.mu.Unlock()
	for _, p := range pending {
		launch, err := e.authorize(ctx, p.reservation)
		if errors.Is(err, store.ErrGangNotReady) {
			continue
		}
		if err != nil {
			e.Logger.Warn("gang rank not launched", "lease_id", p.reservation.Lease.ID, "error", err)
			e.abandonReservation(p.reservation.Lease, p.prepared, err.Error(), "", nil)
		}
		e.mu.Lock()
		delete(e.pendingGang, p.reservation.Lease.ID)
		e.mu.Unlock()
		if err == nil {
			e.launchOnceBrought(ctx, p.reservation, launch)
		}
	}
	return nil
}

func (e *Local) gangEnv(gang *store.GangLaunch) []string {
	if gang == nil {
		return nil
	}
	rank, size := strconv.Itoa(gang.Rank), strconv.Itoa(gang.Size)
	port := strconv.Itoa(gang.MasterPort)
	env := []string{
		"KAIRO_GANG_ID=" + gang.GangID, "KAIRO_GANG_RANK=" + rank, "KAIRO_GANG_SIZE=" + size,
		"KAIRO_GANG_MASTER_ADDR=" + gang.MasterAddr, "KAIRO_GANG_MASTER_PORT=" + port,
		"RANK=" + rank, "WORLD_SIZE=" + size, "LOCAL_RANK=0", "LOCAL_WORLD_SIZE=1", "NODE_RANK=" + rank,
		"MASTER_ADDR=" + gang.MasterAddr, "MASTER_PORT=" + port,
		"PET_NNODES=" + size, "PET_NODE_RANK=" + rank, "PET_MASTER_ADDR=" + gang.MasterAddr, "PET_MASTER_PORT=" + port,
	}
	if gang.Address != "" {
		if p, err := netip.ParsePrefix(gang.Address); err == nil {
			env = append(env, "KAIRO_GANG_ADDRESS="+p.Addr().String())
		}
	}
	return env
}

func (e *Local) cleanupReservation(ctx context.Context, lease store.Lease, resources []store.ResourceInstance, reason string) error {
	providers := make(map[string]provider.Provider)
	for i := len(resources) - 1; i >= 0; i-- {
		resource := resources[i]
		p := e.Providers[resource.ProviderID]
		if p == nil {
			return fmt.Errorf("provider %s is unavailable during reservation cleanup", resource.ProviderID)
		}
		if err := providerAction(ctx, e, resource.ProviderID, func(ctx context.Context) error { return p.Release(ctx, resource) }); err != nil {
			return fmt.Errorf("release resource %s: %w", resource.ID, err)
		}
		providers[resource.ProviderID] = p
	}
	for providerID, p := range providers {
		snapshot, err := providerCall(ctx, e, providerID, p.Observe)
		if err != nil {
			return fmt.Errorf("observe provider %s after reservation cleanup: %w", providerID, err)
		}
		if err = e.Store.ApplyObservationBatch(ctx, providerID, snapshot.Resources, snapshot.Observations, snapshot.Claims); err != nil {
			return err
		}
	}
	return e.Store.ReleaseReservation(ctx, lease.ID, lease.CoordinationEpoch, reason)
}

func (e *Local) reconcileQuiescence(ctx context.Context) error {
	candidates, err := e.Store.ListQuiescenceCandidates(ctx, e.ID)
	if err != nil {
		return err
	}
	if e.quiesceRetry == nil {
		e.quiesceRetry = backoffs{}
	}
	listed := map[string]bool{}
	for _, candidate := range candidates {
		id := candidate.Attempt.ID
		listed[id] = true
		if e.quiesceRetry.waiting(id, time.Now()) {
			continue
		}
		again, err := e.quiesce(ctx, candidate)
		switch {
		case err != nil:
			delay := e.quiesceRetry.failed(id, time.Now(), quiesceRetryFrom, quiesceRetryMost)
			e.Logger.Warn("quiescence not carried out; retrying", "attempt_id", id, "lease_id", candidate.Lease.ID, "error", err, "retry_seconds", delay.Seconds())
		case again:
			e.quiesceRetry.failed(id, time.Now(), quiesceRetryFrom, quiesceRetryMost)
		default:
			e.quiesceRetry.ok(id)
		}
	}
	for id := range e.quiesceRetry {
		if !listed[id] {
			e.quiesceRetry.ok(id)
		}
	}
	return nil
}

func (e *Local) quiesce(ctx context.Context, candidate store.QuiescenceCandidate) (bool, error) {
	allAbsent := true
	for _, process := range candidate.Processes {
		var liveness processidentity.Liveness
		var livenessErr error
		if process.Namespace == "executor" {
			liveness, livenessErr = e.backend().liveness(ctx, candidate.Attempt.ID, process.PID, process.ProcessIdentity)
		} else {
			liveness, livenessErr = processidentity.HostProcessLiveness(process.PID, process.ProcessIdentity)
		}
		if livenessErr != nil || liveness == processidentity.LivenessUnknown {
			allAbsent = false
			e.Logger.Warn("process liveness is unknown; retaining lease", "attempt_id", candidate.Attempt.ID, "pid", process.PID, "namespace", process.Namespace, "error", livenessErr)
			continue
		}
		if liveness == processidentity.LivenessAlive {
			allAbsent = false
			continue
		}
		if err := e.Store.MarkAttemptProcessExited(ctx, candidate.Attempt.ID, process.Role, process.Rank, process.ProcessIdentity); err != nil && !errors.Is(err, store.ErrNotFound) {
			return false, err
		}
	}
	if !allAbsent {
		return false, nil
	}
	if left, err := e.leftBehind(ctx, candidate.Attempt); err != nil || left {
		e.warnLeftBehind(candidate.Attempt.ID, err)
		if err == nil {
			e.endLeftBehind(ctx, candidate.Attempt)
		}
		return false, nil
	}
	refreshed := make(map[string]bool)
	for _, resource := range candidate.Resources {
		p := e.Providers[resource.ProviderID]
		if p == nil {
			return false, fmt.Errorf("provider %s is unavailable during release", resource.ProviderID)
		}
		if err := providerAction(ctx, e, resource.ProviderID, func(ctx context.Context) error { return p.Release(ctx, resource) }); err != nil {
			return false, fmt.Errorf("release resource %s: %w", resource.ID, err)
		}
		refreshed[resource.ProviderID] = false
	}
	for providerID := range refreshed {
		p := e.Providers[providerID]
		snapshot, observeErr := providerCall(ctx, e, providerID, p.Observe)
		if observeErr != nil {
			return false, fmt.Errorf("observe provider %s after release: %w", providerID, observeErr)
		}
		if applyErr := e.Store.ApplyObservationBatch(ctx, providerID, snapshot.Resources, snapshot.Observations, snapshot.Claims); applyErr != nil {
			return false, applyErr
		}
	}
	if err := e.Store.FinalizeQuiescence(ctx, candidate.Attempt.ID, candidate.Lease.ID, candidate.Lease.CoordinationEpoch); err != nil {
		e.Logger.Warn("quiescence not yet proven", "attempt_id", candidate.Attempt.ID, "lease_id", candidate.Lease.ID, "error", err)
		return true, nil
	}
	e.releaseTree(candidate.Attempt.ID)
	return false, nil
}

const terminationGrace = 10 * time.Second

func (e *Local) carryOutQuarantineTerminations(ctx context.Context) error {
	terminations, err := e.Store.ListQuarantineTerminations(ctx, e.ID)
	if err != nil {
		return err
	}
	for _, t := range terminations {
		e.callOffBring(t.AttemptID, "its attempt is to be terminated")
		tree := e.attemptTree(store.ForceStopOrder{AttemptID: t.AttemptID, ExecutionID: t.ExecutionID, PID: t.PID, ProcessIdentity: t.ProcessIdentity})
		alive, err := e.treeAlive(ctx, tree)
		if err != nil {
			e.Logger.Warn("termination: process liveness unknown; retrying", "attempt_id", t.AttemptID, "error", err)
			continue
		}
		if alive {
			e.mu.Lock()
			if e.terminating == nil {
				e.terminating = map[string]time.Time{}
			}
			since, signalled := e.terminating[t.AttemptID]
			if !signalled {
				e.terminating[t.AttemptID] = time.Now()
			}
			e.mu.Unlock()
			switch {
			case !signalled:
				if err := e.stopTreeGracefully(ctx, tree); err != nil {
					e.Logger.Warn("termination: graceful stop unavailable; killing the process tree", "attempt_id", t.AttemptID, "error", err)
					if err := e.killTree(ctx, tree); err != nil {
						e.Logger.Warn("termination: kill failed; retrying", "attempt_id", t.AttemptID, "error", err)
					}
				}
			case time.Since(since) >= terminationGrace && time.Since(e.terminationKilled[t.AttemptID]) >= leftoverKillAgain:
				if e.terminationKilled == nil {
					e.terminationKilled = map[string]time.Time{}
				}
				e.terminationKilled[t.AttemptID] = time.Now()
				if err := e.killTree(ctx, tree); err != nil {
					e.Logger.Warn("termination: kill failed; retrying", "attempt_id", t.AttemptID, "error", err)
				}
			}
			continue
		}
		e.mu.Lock()
		delete(e.terminating, t.AttemptID)
		e.mu.Unlock()
		delete(e.terminationKilled, t.AttemptID)
		if err := e.Store.MarkQuarantineTerminated(ctx, t.AttemptID); err != nil && !errors.Is(err, store.ErrNotFound) {
			e.Logger.Warn("termination not recorded; retrying", "attempt_id", t.AttemptID, "error", err)
			continue
		}
		e.Logger.Info("terminated attempt", "attempt_id", t.AttemptID)
	}
	return nil
}

func resourceBinding(resource store.ResourceInstance) string {
	var value map[string]string
	if json.Unmarshal(resource.Binding, &value) == nil {
		if x := value["uuid"]; x != "" {
			return x
		}
		if x := value["cuda_index"]; x != "" {
			return x
		}
		if x := value["value"]; x != "" {
			return x
		}
	}
	return resource.StableIdentity
}

func (e *Local) launchEnv(launch *store.Launch) []string {
	bindings := make([]string, 0, len(launch.Resources))
	resourceIDs := make([]string, 0, len(launch.Resources))
	for _, resource := range launch.Resources {
		bindings = append(bindings, resourceBinding(resource))
		resourceIDs = append(resourceIDs, resource.ID)
	}
	env := []string{"KAIRO_NODE_ID=" + e.NodeID, "KAIRO_EXECUTOR_ID=" + e.ID, "KAIRO_EXECUTION_ID=" + launch.Execution.ID, "KAIRO_ATTEMPT_ID=" + launch.Attempt.ID, "KAIRO_ATTEMPT_TOKEN=" + launch.WorkerToken, "KAIRO_RESOURCE_IDS=" + strings.Join(resourceIDs, ","), "KAIRO_RESOURCE_BINDINGS=" + strings.Join(bindings, ","), "KAIRO_API_URL=" + e.apiURLFor(launch)}
	if e.APICA != "" {
		env = append(env, "KAIRO_API_CA="+e.APICA)
	}
	if launch.InputContinuationRef != nil {
		env = append(env, "KAIRO_CONTINUATION_REF="+*launch.InputContinuationRef)
	}
	env = append(env, e.gangEnv(launch.Gang)...)
	if len(bindings) > 0 {
		env = append(env, "CUDA_VISIBLE_DEVICES="+strings.Join(bindings, ","))
	}
	env = append(env, e.scratchEnv(launch)...)
	env = append(env, e.outputEnv(launch)...)
	env = append(env, e.cacheEnv(launch)...)
	for _, in := range launch.Inputs {
		if in.Path != "" {
			env = append(env, datainput.EnvName(in.Name)+"="+in.Path)
		}
	}
	return env
}

func (e *Local) checkInputs(launch *store.Launch) error {
	for _, in := range launch.Inputs {
		if in.Problem != "" {
			return fmt.Errorf("input %s: %s", in.Name, in.Problem)
		}
		r, err := openDirPath(in.Path, false)
		if err != nil {
			if errors.Is(sourceGone(in.Path, err), errSourceGone) && in.Object != "" {
				ctx, cancel := context.WithTimeout(context.Background(), scratchCallTimeout)
				if gerr := e.Store.InputGone(ctx, e.ID, in.Object, in.Path); gerr != nil {
					e.Logger.Warn("input gone, not recorded", "object_id", in.Object, "path", in.Path, "error", gerr)
				}
				cancel()
				return fmt.Errorf("input %s (%s) is gone from there; rerun to have it brought from a durable copy: %w", in.Name, in.Path, err)
			}
			if info, ferr := os.Lstat(in.Path); ferr == nil && info.Mode().IsRegular() && in.Object != "" {
				ctx, cancel := context.WithTimeout(context.Background(), scratchCallTimeout)
				if ferr := e.Store.InputIsFile(ctx, e.ID, in.Object, in.Path); ferr != nil {
					e.Logger.Warn("input is a file, not recorded", "object_id", in.Object, "path", in.Path, "error", ferr)
				}
				cancel()
				return fmt.Errorf("input %s (%s) is a file, not a directory; rerun to have it brought as a directory holding it", in.Name, in.Path)
			}
			return fmt.Errorf("input %s (%s): %w", in.Name, in.Path, err)
		}
		r.Close()
	}
	return nil
}

func envKey(name string) string {
	if runtime.GOOS == "windows" {
		return strings.ToUpper(name)
	}
	return name
}

func envName(kv string) string {
	name, _, _ := strings.Cut(kv, "=")
	return name
}

func hasEnv(env []string, name string) bool {
	for _, kv := range env {
		if envKey(envName(kv)) == envKey(name) {
			return true
		}
	}
	return false
}

func (e *Local) apiURLFor(launch *store.Launch) string {
	if launch.Service != nil && launch.Service.API != "" {
		return "https://" + launch.Service.API
	}
	return e.APIURL
}

func (e *Local) attemptEnv(launch *store.Launch) []string {
	launchEnv := e.launchEnv(launch)
	given := map[string]bool{}
	for _, kv := range launchEnv {
		given[envKey(envName(kv))] = true
	}
	own := make([]string, 0, len(launch.Env)+len(launchEnv))
	for _, name := range envspec.Names(launch.Env) {
		if !given[envKey(name)] {
			own = append(own, name+"="+launch.Env[name])
		}
	}
	return append(own, launchEnv...)
}

func openAttemptLog(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err = f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (e *Local) start(launch *store.Launch) error {
	if err := e.checkLaunchLogSpace(); err != nil {
		return err
	}
	if err := e.checkInputs(launch); err != nil {
		return err
	}
	if err := e.storeWork().checkStore(launch); err != nil {
		return err
	}
	if e.Kind == config.KindWSLC {
		ctx, cancel := context.WithTimeout(context.Background(), engineRestartTimeout)
		err := e.wslcEngine().ensure(ctx)
		cancel()
		if err != nil {
			return fmt.Errorf("container engine: %w", err)
		}
	}
	e.beginLaunch(launch.Attempt.ID)
	e.makeScratch(launch)
	e.makeOutput(launch)
	e.makeCache(launch)
	launched := false
	defer func() {
		if !launched {
			e.endFailedLaunch(launch.Attempt.ID)
		}
	}()
	cmd, err := e.backend().launcher(launch)
	e.forgetScratch(launch.Attempt.ID)
	if err != nil {
		return err
	}
	prepareProcessTree(cmd)
	id := launch.Attempt.ID
	job := ""
	if runtime.GOOS == "windows" {
		job = "kairo-attempt-" + id
	}
	forgetRecord(e.LogDir, id)
	if err := os.MkdirAll(recordsDir(e.LogDir), 0o755); err != nil {
		return err
	}
	shim, goAhead, err := shimCommand(cmd, exitPath(e.LogDir, id))
	if err != nil {
		return err
	}
	readEnd := shim.Stdin.(*os.File)
	outPath := filepath.Join(e.LogDir, id+".stdout.log")
	errPath := filepath.Join(e.LogDir, id+".stderr.log")
	stdout, err := openAttemptLog(outPath)
	if err != nil {
		readEnd.Close()
		goAhead.Close()
		return err
	}
	stderr, err := openAttemptLog(errPath)
	if err != nil {
		stdout.Close()
		readEnd.Close()
		goAhead.Close()
		return err
	}
	closeLogs := func() {
		stdout.Close()
		stderr.Close()
	}
	shim.Stdout, shim.Stderr = stdout, stderr
	err = shim.Start()
	readEnd.Close()
	if err != nil {
		goAhead.Close()
		closeLogs()
		return err
	}
	tree, treeErr := attachTree(shim, job)
	if treeErr != nil {
		e.Logger.Warn("attempt process tree not tracked", "attempt_id", id, "error", treeErr)
	}
	identity, identityErr := processidentity.ForPID(shim.Process.Pid)
	if identityErr != nil {
		goAhead.Close()
		e.killUnactivated(launch, shim, tree, "")
		closeLogs()
		return fmt.Errorf("read process creation identity: %w", identityErr)
	}
	err = e.retryUnanswered(context.Background(), func() error {
		return e.Store.ActivateLaunch(context.Background(), id, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, shim.Process.Pid, identity)
	})
	record := AttemptRecord{AttemptID: id, ExecutorID: e.ID, LeaseID: launch.Lease.ID, Epoch: launch.Lease.CoordinationEpoch,
		RunID: launch.RunID, PID: shim.Process.Pid, Identity: identity, Job: job, Cache: e.cacheOf(launch), Kind: e.Kind, NodeID: e.NodeID}
	if err == nil {
		err = writeRecord(e.LogDir, record)
	}
	if err == nil {
		err = sendGoAhead(goAhead)
	}
	if err != nil {
		goAhead.Close()
		e.killUnactivated(launch, shim, tree, identity)
		forgetRecord(e.LogDir, id)
		closeLogs()
		return err
	}
	go e.recordLogPaths(launch, outPath, errPath)
	e.mu.Lock()
	e.running[id] = shim.Process.Pid
	if tree != nil {
		if e.trees == nil {
			e.trees = map[string]*treeHandle{}
		}
		e.trees[id] = tree
	}
	e.mu.Unlock()
	e.trackUsage(id, shim.Process.Pid, identity)
	go func() {
		waitErr := shim.Wait()
		exit, written := readExit(e.LogDir, id)
		if !written {
			exit = shim.ProcessState.ExitCode()
			e.Logger.Info("attempt's shim exited without writing its exit", "attempt_id", id, "exit", exit, "wait_error", waitErr)
		}
		e.finishAttempt(record, exit, closeLogs)
	}()
	launched = true
	return nil
}

func (e *Local) beginLaunch(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, there := e.running[id]; !there {
		e.running[id] = 0
	}
}

func (e *Local) endFailedLaunch(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.outputRuns, id)
	if e.running[id] == 0 {
		delete(e.running, id)
		if err := removeAttemptSecrets(e.ID, id); err != nil {
			e.Logger.Warn("secrets of a launch that failed not removed", "attempt_id", id, "error", err)
		}
	}
	e.endCacheUseLocked(id)
}

func (e *Local) finishAttempt(r AttemptRecord, exit int, closeLogs func()) {
	last := e.lastUsage(r.AttemptID)
	e.untrackUsage(r.AttemptID)
	e.recordRAMHeldAtExit(r.AttemptID, last)
	if closeLogs != nil {
		closeLogs()
	}
	e.checkLogSpaceAtExit(r.AttemptID)
	if e.FlushLogs != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := e.FlushLogs(ctx, r.AttemptID); err != nil {
			e.Logger.Warn("attempt logs not shipped at exit; retrying in the background", "attempt_id", r.AttemptID, "error", err)
		}
		cancel()
	}
	signal := ""
	if exit == shimNotStarted {
		if why, ok := readNotStarted(e.containerDir(r.AttemptID)); ok {
			signal = store.NotStartedSignal
			e.Logger.Warn("the attempt's container never started", "attempt_id", r.AttemptID, "error", why)
			e.engineCheckSoon()
		}
	}
	e.learnUnowned(r.AttemptID)
	if signal == "" && exit != 0 {
		if why, ok := readRAMExceeded(e.containerDir(r.AttemptID)); ok {
			signal = store.RAMExceededSignal
			e.Logger.Warn("the attempt used more RAM than it declared", "attempt_id", r.AttemptID, "detail", why)
		}
	}
	if signal == "" && exit != 0 {
		signal = e.exitSignal(r.AttemptID, exit)
	}
	e.mu.Lock()
	delete(e.running, r.AttemptID)
	e.mu.Unlock()
	for delay := time.Second; ; delay = min(2*delay, time.Minute) {
		err := e.Store.RecordTerminal(context.Background(), r.AttemptID, r.LeaseID, r.Epoch, exit, signal)
		if err == nil {
			break
		}
		e.Logger.Error("could not record attempt exit", "attempt_id", r.AttemptID, "error", err)
		if errors.Is(err, store.ErrStaleEpoch) || errors.Is(err, store.ErrNotFound) {
			e.releaseTree(r.AttemptID)
			break
		}
		time.Sleep(delay)
	}
	forgetRecord(e.LogDir, r.AttemptID)
	e.backend().ended(r.AttemptID)
	e.mu.Lock()
	delete(e.running, r.AttemptID)
	delete(e.outputRuns, r.AttemptID)
	e.endCacheUseLocked(r.AttemptID)
	e.mu.Unlock()
	e.forgetLogProblems(r.AttemptID)
}

func (e *Local) recordLogPaths(launch *store.Launch, outPath, errPath string) {
	deadline := time.Now().Add(30 * time.Minute)
	for delay := time.Second; ; delay = min(2*delay, time.Minute) {
		err := e.Store.SetAttemptLogPaths(context.Background(), launch.Attempt.ID, launch.Lease.CoordinationEpoch, outPath, errPath)
		if err == nil {
			return
		}
		if errors.Is(err, store.ErrStaleEpoch) || errors.Is(err, store.ErrNotFound) || time.Now().After(deadline) {
			e.Logger.Error("attempt log paths not recorded", "attempt_id", launch.Attempt.ID, "error", err)
			return
		}
		e.Logger.Warn("attempt log paths not recorded; retrying", "attempt_id", launch.Attempt.ID, "error", err)
		time.Sleep(delay)
	}
}
