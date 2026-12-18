package agentclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kairo/internal/agentops"
	"kairo/internal/api"
	"kairo/internal/buildinfo"
	"kairo/internal/loader"
	"kairo/internal/machine"
	"kairo/internal/store"
)

type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
	Clock   func() time.Time
}

func New(baseURL, token string, tlsConfig *tls.Config) *Client {
	if tlsConfig != nil {
		tlsConfig = tlsConfig.Clone()
	}
	transport := &http.Transport{Proxy: nil, TLSClientConfig: tlsConfig, ForceAttemptHTTP2: true, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 15 * time.Second}
	swap := &swapTransport{}
	swap.cur.Store(transport)
	return &Client{BaseURL: strings.TrimRight(baseURL, "/"), Token: token, HTTP: &http.Client{
		Timeout: 60 * time.Second, Transport: swap,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

type swapTransport struct {
	cur atomic.Pointer[http.Transport]
}

func (s *swapTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return s.cur.Load().RoundTrip(r)
}

func (s *swapTransport) CloseIdleConnections() {
	s.cur.Load().CloseIdleConnections()
}

func (c *Client) DialWith(dial func(ctx context.Context, network, addr string) (net.Conn, error)) {
	switch t := c.HTTP.Transport.(type) {
	case *http.Transport:
		t.DialContext = dial
	case *swapTransport:
		t.cur.Load().DialContext = dial
	}
}

func (c *Client) Reconnect() {
	s, ok := c.HTTP.Transport.(*swapTransport)
	if !ok {
		c.HTTP.CloseIdleConnections()
		return
	}
	old := s.cur.Load()
	s.cur.Store(old.Clone())
	old.CloseIdleConnections()
}

type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("agent API %d: %s", e.Status, e.Message) }

func (e *Error) HTTPStatus() int { return e.Status }

func (c *Client) call(ctx context.Context, op string, body, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/api/agent/"+op, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.Token)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
			Code  string `json:"code"`
		}
		_ = json.Unmarshal(raw, &e)
		if sentinel := api.ErrorForCode(e.Code); sentinel != nil {
			return fmt.Errorf("%w: %s", sentinel, e.Error)
		}
		return &Error{Status: resp.StatusCode, Message: e.Error}
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func do[Req, Resp any](ctx context.Context, c *Client, op agentops.Op[Req, Resp], req Req) (Resp, error) {
	var out Resp
	err := c.call(ctx, op.Name, req, &out)
	return out, err
}

func done[Req any](ctx context.Context, c *Client, op agentops.Op[Req, agentops.OK], req Req) error {
	_, err := do(ctx, c, op, req)
	return err
}

type Provider = agentops.Provider

func (c *Client) Register(ctx context.Context, node store.Node, executors []store.Executor, providers []Provider) (map[string]int, error) {
	out, err := c.RegisterAdopting(ctx, node, executors, providers, nil, nil)
	return out.StaleLeases, err
}

func (c *Client) RegisterAdopting(ctx context.Context, node store.Node, executors []store.Executor, providers []Provider, adopt []store.AdoptedAttempt, absent []store.AbsentAttempt) (agentops.RegisterAnswer, error) {
	req := agentops.RegisterRequest{Node: node, Executors: executors, Providers: providers, Adopt: adopt, Absent: absent, Build: buildinfo.Version()}
	if seconds, ok := uptimeSeconds(); ok {
		req.UptimeSeconds = &seconds
	}
	out, err := do(ctx, c, agentops.Register, req)
	var refused *Error
	if errors.As(err, &refused) && strings.Contains(refused.Message, `unknown field "build"`) {
		req.Build = ""
		return do(ctx, c, agentops.Register, req)
	}
	return out, err
}

func (c *Client) ApplyObservationBatch(ctx context.Context, providerID string, resources []store.ResourceInstance, observations []store.Observation, claims []store.ExternalClaim) error {
	clock := c.Clock
	if clock == nil {
		clock = time.Now
	}
	return done(ctx, c, agentops.Observations, agentops.ObservationRequest{ProviderID: providerID, Resources: resources, Observations: observations, Claims: claims,
		SentAt: clock().UTC().Format(time.RFC3339Nano)})
}

func (c *Client) ReserveNext(ctx context.Context, executorID string) (*store.Reservation, error) {
	out, err := do(ctx, c, agentops.ReserveNext, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Reservation, err
}

func (c *Client) EnsureRoom(ctx context.Context, executorID string) ([]string, error) {
	out, err := do(ctx, c, agentops.EnsurePreemption, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Commands, err
}

func (c *Client) Declare(ctx context.Context, nodeID string, d *machine.Declaration, hash, readError string, dryRun bool) (store.DeclareResult, error) {
	return do(ctx, c, agentops.Declare, agentops.DeclareRequest{NodeID: nodeID, Declaration: d, Hash: hash, ReadError: readError, DryRun: dryRun})
}

func (c *Client) Withdraw(ctx context.Context, nodeID string) (store.DeclareResult, error) {
	return do(ctx, c, agentops.Declare, agentops.DeclareRequest{NodeID: nodeID, Hash: "missing", Absent: true})
}

func (c *Client) NodeStores(ctx context.Context, nodeID string) ([]machine.Store, error) {
	out, err := do(ctx, c, agentops.Stores, agentops.NodeRequest{NodeID: nodeID})
	return out.Stores, err
}

func (c *Client) ObserveStore(ctx context.Context, obs store.StoreObservation) ([]string, error) {
	out, err := do(ctx, c, agentops.StoreObservation, agentops.StoreObservationRequest{Observation: obs})
	return out.RemovePacks, err
}

func (c *Client) RecordAttemptScratch(ctx context.Context, scratch store.AttemptScratch) error {
	return done(ctx, c, agentops.AttemptScratch, agentops.AttemptScratchRequest{Scratch: scratch})
}

func (c *Client) RecordRunOutput(ctx context.Context, out store.RunOutput) error {
	return done(ctx, c, agentops.RunOutput, agentops.RunOutputRequest{Output: out})
}

func (c *Client) PacksToMake(ctx context.Context, executorID string) ([]store.PackOrder, error) {
	out, err := do(ctx, c, agentops.PacksToMake, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Packs, err
}

func (c *Client) RecordPack(ctx context.Context, made store.PackMade) error {
	return done(ctx, c, agentops.RecordPack, agentops.RecordPackRequest{Made: made})
}

func (c *Client) CopiesToMake(ctx context.Context, executorID string) ([]store.CopyOrder, error) {
	out, err := do(ctx, c, agentops.CopiesToMake, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Copies, err
}

func (c *Client) RecordSupersession(ctx context.Context, executorID, objectID, storeID string, later []string, dropped int, covered bool) error {
	return done(ctx, c, agentops.RecordSupersession, agentops.SupersessionRequest{ExecutorID: executorID, ObjectID: objectID, StoreID: storeID, Later: later, Dropped: dropped, Covered: covered})
}

func (c *Client) CheckpointRemovalsToMake(ctx context.Context, executorID string) ([]store.CheckpointRemoval, error) {
	out, err := do(ctx, c, agentops.RemovalsToMake, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Removals, err
}

func (c *Client) SettleCheckpointRemoval(ctx context.Context, settled store.RemovalSettled) error {
	return done(ctx, c, agentops.SettleRemoval, agentops.SettleRemovalRequest{Settled: settled})
}

func (c *Client) AbandonCopy(ctx context.Context, executorID, objectID, storeID, reserved string) error {
	return done(ctx, c, agentops.AbandonCopy, agentops.AbandonCopyRequest{ExecutorID: executorID, ObjectID: objectID, StoreID: storeID, Reserved: reserved})
}

func (c *Client) RecordDescribed(ctx context.Context, executorID, objectID, storeID string) error {
	return done(ctx, c, agentops.RecordDescribed, agentops.ObjectStoreRequest{ExecutorID: executorID, ObjectID: objectID, StoreID: storeID})
}

func (c *Client) AbandonPack(ctx context.Context, executorID, objectID, reason string) error {
	return done(ctx, c, agentops.AbandonPack, agentops.AbandonPackRequest{ExecutorID: executorID, ObjectID: objectID, Reason: reason})
}

func (c *Client) RecordEngineHealth(ctx context.Context, executorID, problem string) error {
	return done(ctx, c, agentops.EngineHealth, agentops.EngineHealthRequest{ExecutorID: executorID, Problem: problem})
}

func (c *Client) RecordPackProblem(ctx context.Context, executorID, objectID, problem string) error {
	return done(ctx, c, agentops.PackProblem, agentops.PackProblemRequest{ExecutorID: executorID, ObjectID: objectID, Problem: problem})
}

func (c *Client) InventoryDurable(ctx context.Context, l store.DurableListing) (store.DurableInventory, error) {
	return do(ctx, c, agentops.InventoryDurable, agentops.InventoryRequest{Listing: l})
}

func (c *Client) AdoptCopies(ctx context.Context, executorID, storeID, root string, copies []store.AdoptedCopy) (int, error) {
	out, err := do(ctx, c, agentops.AdoptCopies, agentops.AdoptCopiesRequest{ExecutorID: executorID, StoreID: storeID, Root: root, Copies: copies})
	return out.Adopted, err
}

func (c *Client) ClaimShed(ctx context.Context, executorID, objectID, storeID string) error {
	return done(ctx, c, agentops.ClaimShed, agentops.ObjectStoreRequest{ExecutorID: executorID, ObjectID: objectID, StoreID: storeID})
}

func (c *Client) RawPlaced(ctx context.Context, executorID, storeID, root string, f loader.File) error {
	return done(ctx, c, agentops.RawPlaced, agentops.RawPlacedRequest{ExecutorID: executorID, StoreID: storeID, Root: root, File: f})
}

func (c *Client) RawIdentity(ctx context.Context, executorID, url string) (loader.File, bool, error) {
	out, err := do(ctx, c, agentops.RawIdentity, agentops.RawIdentityRequest{ExecutorID: executorID, URL: url})
	return out.File, out.Found, err
}

func (c *Client) RawSources(ctx context.Context, executorID, url string) ([]store.RawSource, error) {
	out, err := do(ctx, c, agentops.RawSources, agentops.RawIdentityRequest{ExecutorID: executorID, URL: url})
	return out.Sources, err
}

func (c *Client) AuthorizeRawRead(ctx context.Context, nodeID, sha256, token string) (store.PackRead, error) {
	out, err := do(ctx, c, agentops.RawRead, agentops.RawReadRequest{NodeID: nodeID, SHA256: sha256, Token: token})
	return out.Read, err
}

func (c *Client) ObjectFileSources(ctx context.Context, executorID, url string) (store.ObjectFileSources, error) {
	out, err := do(ctx, c, agentops.ObjectSources, agentops.RawIdentityRequest{ExecutorID: executorID, URL: url})
	return out.Sources, err
}

func (c *Client) AuthorizeObjectRead(ctx context.Context, nodeID, objectID, path, token string) (store.ObjectRead, error) {
	out, err := do(ctx, c, agentops.ObjectRead, agentops.ObjectReadRequest{NodeID: nodeID, ObjectID: objectID, Path: path, Token: token})
	return out.Read, err
}

func (c *Client) RecordDatabaseCheck(ctx context.Context, check store.DatabaseCheck) (store.DatabaseCheckResult, error) {
	out, err := do(ctx, c, agentops.DatabaseChecked, agentops.DatabaseCheckRequest{Check: check})
	return out.Result, err
}

func (c *Client) RawRecords(ctx context.Context, executorID string, count store.RecordsCount) error {
	return done(ctx, c, agentops.RawRecords, agentops.RawRecordsRequest{ExecutorID: executorID, Count: count})
}

func (c *Client) KeepIdentity(ctx context.Context, executorID, objectID, storeID, list string) error {
	return done(ctx, c, agentops.KeepIdentity, agentops.KeepIdentityRequest{ExecutorID: executorID, ObjectID: objectID, StoreID: storeID, List: list})
}

func (c *Client) InputGone(ctx context.Context, executorID, objectID, path string) error {
	return done(ctx, c, agentops.InputGone, agentops.InputPathRequest{ExecutorID: executorID, ObjectID: objectID, Path: path})
}

func (c *Client) InputIsFile(ctx context.Context, executorID, objectID, path string) error {
	return done(ctx, c, agentops.InputIsFile, agentops.InputPathRequest{ExecutorID: executorID, ObjectID: objectID, Path: path})
}

func (c *Client) InPlaceSources(ctx context.Context, executorID string) ([]store.InPlaceSource, error) {
	out, err := do(ctx, c, agentops.InPlaceSources, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Sources, err
}

func (c *Client) RecordCopy(ctx context.Context, made store.CopyMade) error {
	return done(ctx, c, agentops.RecordCopy, agentops.RecordCopyRequest{Made: made})
}

func (c *Client) FetchesToMake(ctx context.Context, executorID string) ([]store.FetchOrder, error) {
	out, err := do(ctx, c, agentops.FetchesToMake, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Fetches, err
}

func (c *Client) RecordFetch(ctx context.Context, made store.FetchMade) error {
	return done(ctx, c, agentops.RecordFetch, agentops.RecordFetchRequest{Made: made})
}

func (c *Client) RefuseFetch(ctx context.Context, refused store.FetchRefused) error {
	return done(ctx, c, agentops.RefuseFetch, agentops.RefuseFetchRequest{Refused: refused})
}

func (c *Client) AuthorizePackRead(ctx context.Context, nodeID, objectID, token string) (store.PackRead, error) {
	out, err := do(ctx, c, agentops.PackRead, agentops.PackReadRequest{NodeID: nodeID, ObjectID: objectID, Token: token})
	return out.Read, err
}

func (c *Client) AuthorizeService(ctx context.Context, nodeID, attemptID string, hostPort int, token string) (string, error) {
	out, err := do(ctx, c, agentops.ServiceAuthorize, agentops.ServiceAuthorizeRequest{NodeID: nodeID, AttemptID: attemptID, HostPort: hostPort, Token: token})
	return out.Target, err
}

func (c *Client) NetBenches(ctx context.Context, nodeID string) ([]store.NetBench, error) {
	out, err := do(ctx, c, agentops.NetBenches, agentops.NetBenchesRequest{NodeID: nodeID})
	return out.Benches, err
}

func (c *Client) NetBenchStatus(ctx context.Context, nodeID, runID string) (store.BenchStatus, error) {
	out, err := do(ctx, c, agentops.NetBenchStatus, agentops.NetBenchRequest{NodeID: nodeID, RunID: runID})
	return out.Status, err
}

func (c *Client) NetBenchStart(ctx context.Context, nodeID, runID string, start store.BenchStart) error {
	return done(ctx, c, agentops.NetBenchStart, agentops.NetBenchStartRequest{NodeID: nodeID, RunID: runID, Start: start})
}

func (c *Client) NetBenchPoints(ctx context.Context, nodeID, runID string, points []store.BenchPoint) error {
	return done(ctx, c, agentops.NetBenchPoints, agentops.NetBenchPointsRequest{NodeID: nodeID, RunID: runID, Points: points})
}

func (c *Client) NetBenchKind(ctx context.Context, nodeID, runID, kind string, ref store.BenchReference) error {
	return done(ctx, c, agentops.NetBenchKind, agentops.NetBenchKindRequest{NodeID: nodeID, RunID: runID, Kind: kind, Reference: ref})
}

func (c *Client) NetBenchFinish(ctx context.Context, nodeID, runID string, finish store.BenchFinish) error {
	return done(ctx, c, agentops.NetBenchFinish, agentops.NetBenchFinishRequest{NodeID: nodeID, RunID: runID, Finish: finish})
}

func (c *Client) AuthorizeBenchNet(ctx context.Context, nodeID, runID, token string) error {
	return done(ctx, c, agentops.NetBenchAuthorize, agentops.NetBenchAuthorizeRequest{NodeID: nodeID, RunID: runID, Token: token})
}

func (c *Client) DeletionsToMake(ctx context.Context, executorID string) ([]store.DeletionOrder, error) {
	out, err := do(ctx, c, agentops.DeletionsToMake, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Deletions, err
}

func (c *Client) SettleDeletion(ctx context.Context, settled store.ObjectDeletion) error {
	return done(ctx, c, agentops.SettleDeletion, agentops.SettleDeletionRequest{Settled: settled})
}

func (c *Client) EvictionsToMake(ctx context.Context, executorID string, rawWanted map[string]int64) ([]store.EvictionOrder, error) {
	out, err := do(ctx, c, agentops.EvictionsToMake, agentops.EvictionsRequest{ExecutorID: executorID, RawWanted: rawWanted})
	return out.Evictions, err
}

func (c *Client) SettleEviction(ctx context.Context, settled store.EvictionSettled) error {
	return done(ctx, c, agentops.SettleEviction, agentops.SettleEvictionRequest{Settled: settled})
}

func (c *Client) ScrubsToMake(ctx context.Context, executorID string) ([]store.ScrubOrder, error) {
	out, err := do(ctx, c, agentops.ScrubsToMake, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Scrubs, err
}

func (c *Client) RecordScrub(ctx context.Context, result store.ScrubResult) error {
	return done(ctx, c, agentops.RecordScrub, agentops.RecordScrubRequest{Result: result})
}

func (c *Client) TrimsToMake(ctx context.Context, nodeID string) ([]store.TrimOrder, error) {
	out, err := do(ctx, c, agentops.TrimsToMake, agentops.NodeRequest{NodeID: nodeID})
	return out.Trims, err
}

func (c *Client) RecordTrim(ctx context.Context, nodeID string, trimmed store.TrimDone) error {
	return done(ctx, c, agentops.RecordTrim, agentops.RecordTrimRequest{NodeID: nodeID, Done: trimmed})
}

func (c *Client) ReportAttemptsAbsent(ctx context.Context, executorID string, absent []store.AbsentAttempt) error {
	return done(ctx, c, agentops.AttemptsAbsent, agentops.AttemptsAbsentRequest{ExecutorID: executorID, Absent: absent})
}

func (c *Client) ScratchToSettle(ctx context.Context, executorID string) ([]store.ScratchSettlement, error) {
	out, err := do(ctx, c, agentops.ScratchToSettle, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Scratch, err
}

func (c *Client) SettleScratch(ctx context.Context, settled store.ScratchSettled) error {
	return done(ctx, c, agentops.SettleScratch, agentops.SettleScratchRequest{Settled: settled})
}

func (c *Client) SourcesInUse(ctx context.Context, executorID string) ([]string, error) {
	out, err := do(ctx, c, agentops.SourcesInUse, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Sources, err
}

func (c *Client) ListUnlaunchedLeases(ctx context.Context, executorID string, olderThan time.Duration) ([]store.UnlaunchedLease, error) {
	out, err := do(ctx, c, agentops.UnlaunchedLeases, agentops.UnlaunchedRequest{ExecutorID: executorID, OlderThanSeconds: olderThan.Seconds()})
	return out.Leases, err
}

func (c *Client) ValidateReservation(ctx context.Context, leaseID string, epoch int64) error {
	return done(ctx, c, agentops.ValidateReservation, agentops.LeaseRequest{LeaseID: leaseID, Epoch: epoch})
}

func (c *Client) MarkLeasePrepared(ctx context.Context, leaseID string, epoch int64) error {
	return done(ctx, c, agentops.MarkLeasePrepared, agentops.LeaseRequest{LeaseID: leaseID, Epoch: epoch})
}

func (c *Client) ReleaseReservation(ctx context.Context, leaseID string, epoch int64, reason string) error {
	return done(ctx, c, agentops.ReleaseReservation, agentops.LeaseRequest{LeaseID: leaseID, Epoch: epoch, Reason: reason})
}

func (c *Client) AuthorizeLaunch(ctx context.Context, reservation *store.Reservation) (*store.Launch, error) {
	out, err := do(ctx, c, agentops.AuthorizeLaunch, agentops.AuthorizeRequest{Reservation: *reservation})
	if err != nil {
		return nil, err
	}
	if out.Launch == nil {
		return nil, errors.New("authorize-launch returned no launch")
	}
	return out.Launch, nil
}

func (c *Client) ActivateLaunch(ctx context.Context, attemptID, leaseID string, epoch int64, token string, pid int, processIdentity string) error {
	return done(ctx, c, agentops.ActivateLaunch, agentops.ActivateRequest{AttemptID: attemptID, LeaseID: leaseID, Epoch: epoch, Token: token, PID: pid, ProcessIdentity: processIdentity})
}

func (c *Client) SetAttemptLogPaths(ctx context.Context, attemptID string, epoch int64, stdoutPath, stderrPath string) error {
	return done(ctx, c, agentops.SetLogPaths, agentops.LogPathsRequest{AttemptID: attemptID, Epoch: epoch, StdoutPath: stdoutPath, StderrPath: stderrPath})
}

func (c *Client) RecordAttemptLogProblem(ctx context.Context, attemptID string, problem store.LogProblem) error {
	return done(ctx, c, agentops.LogProblem, agentops.LogProblemRequest{AttemptID: attemptID, Problem: problem})
}

func (c *Client) MarkAttemptProcessExited(ctx context.Context, attemptID, role string, rank int, identity string) error {
	return done(ctx, c, agentops.MarkProcessExited, agentops.ProcessExitedRequest{AttemptID: attemptID, Role: role, Rank: rank, Identity: identity})
}

func (c *Client) RecordTerminal(ctx context.Context, attemptID, leaseID string, epoch int64, exitCode int, exitSignal string) error {
	return done(ctx, c, agentops.RecordTerminal, agentops.TerminalRequest{AttemptID: attemptID, LeaseID: leaseID, Epoch: epoch, ExitCode: exitCode, ExitSignal: exitSignal})
}

func (c *Client) ListQuiescenceCandidates(ctx context.Context, executorID string) ([]store.QuiescenceCandidate, error) {
	out, err := do(ctx, c, agentops.QuiescenceCandidates, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Candidates, err
}

func (c *Client) FinalizeQuiescence(ctx context.Context, attemptID, leaseID string, epoch int64) error {
	return done(ctx, c, agentops.FinalizeQuiescence, agentops.AttemptLeaseRequest{AttemptID: attemptID, LeaseID: leaseID, Epoch: epoch})
}

func (c *Client) ListQuarantineTerminations(ctx context.Context, executorID string) ([]store.QuarantineTermination, error) {
	out, err := do(ctx, c, agentops.QuarantineTerms, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Terminations, err
}

func (c *Client) MarkQuarantineTerminated(ctx context.Context, attemptID string) error {
	return done(ctx, c, agentops.QuarantineTerminated, agentops.AttemptRequest{AttemptID: attemptID})
}

func (c *Client) ForceStopOrders(ctx context.Context, executorID string) ([]store.ForceStopOrder, error) {
	out, err := do(ctx, c, agentops.ForceStopOrders, agentops.ExecutorRequest{ExecutorID: executorID})
	return out.Orders, err
}

func (c *Client) AckForceStop(ctx context.Context, attemptID, phase string, detail json.RawMessage) error {
	return done(ctx, c, agentops.ForceStopAcked, agentops.ForceStopAck{AttemptID: attemptID, Phase: phase, Detail: detail})
}

func (c *Client) RecordAttemptUsage(ctx context.Context, attemptID string, u store.AttemptUsage) error {
	return done(ctx, c, agentops.AttemptUsed, agentops.UsageOf(attemptID, u))
}

func (c *Client) RecordAttemptStreams(ctx context.Context, attemptID string, streams []store.AttemptStream) error {
	return done(ctx, c, agentops.AttemptStreamsSaid, agentops.AttemptStreams{AttemptID: attemptID, Streams: streams})
}

func (c *Client) RegisterController(ctx context.Context, node store.Node, version string) error {
	_, err := do(ctx, c, agentops.ControllerRegister, agentops.ControllerRegisterRequest{Node: node, Version: version})
	return err
}

func (c *Client) DeviceSettings(ctx context.Context, nodeID string) ([]store.ControlledDevice, error) {
	out, err := do(ctx, c, agentops.DeviceSettings, agentops.NodeRequest{NodeID: nodeID})
	return out.Devices, err
}

func (c *Client) ReportDevices(ctx context.Context, nodeID string, reports []store.DeviceReport) ([]string, error) {
	out, err := do(ctx, c, agentops.DeviceReport, agentops.DeviceReportRequest{NodeID: nodeID, Reports: reports})
	return out.Skipped, err
}

func (c *Client) ReportSamples(ctx context.Context, nodeID string, samples []store.ControllerSample) ([]string, error) {
	out, err := do(ctx, c, agentops.DeviceSamples, agentops.DeviceSamplesRequest{NodeID: nodeID, Samples: samples})
	return out.Skipped, err
}

func (c *Client) appendLog(ctx context.Context, name string, offset int64, data []byte) (int64, error) {
	payload, err := json.Marshal(api.AgentLogAppend{Name: name, Offset: offset, Data: data})
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/api/agent/logs", bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.Token)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var out struct {
		Size  int64  `json:"size"`
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return 0, err
	}
	switch {
	case resp.StatusCode == http.StatusOK:
		return out.Size, nil
	case out.Code == "log_gap":
		return 0, &GapError{Size: out.Size}
	case api.ErrorForCode(out.Code) != nil:
		return 0, api.ErrorForCode(out.Code)
	default:
		return 0, &Error{Status: resp.StatusCode, Message: out.Error}
	}
}

type GapError struct{ Size int64 }

func (e *GapError) Error() string { return fmt.Sprintf("log gap; daemon has %d bytes", e.Size) }

type LogShipper struct {
	Client      *Client
	Dir         string
	Interval    time.Duration
	Chunk       int
	ReportAfter time.Duration
	Keep        time.Duration
	LastTimeout time.Duration
	Clock       func() time.Time

	mu      sync.Mutex
	shipped map[string]int64
	refused map[string]bool
	failing map[string]*shipFailure
}

type shipFailure struct {
	since    time.Time
	err      string
	reported bool
}

func (s *LogShipper) Run(ctx context.Context) error {
	if s.Interval == 0 {
		s.Interval = 2 * time.Second
	}
	ticker := time.NewTicker(s.Interval)
	defer ticker.Stop()
	for {
		s.Sweep(ctx)
		select {
		case <-ctx.Done():
			s.SweepLast()
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

const (
	shipLastTimeout = 10 * time.Second
	defaultLogKeep  = 7 * 24 * time.Hour
)

func (s *LogShipper) SweepLast() {
	limit := s.LastTimeout
	if limit <= 0 {
		limit = shipLastTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	s.Sweep(ctx)
}

func unreachable(err error) bool {
	var netErr net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.As(err, &netErr)
}

func (s *LogShipper) running(name string) bool {
	attemptID, _, _ := strings.Cut(name, ".")
	_, err := os.Stat(filepath.Join(s.Dir, "running", attemptID+".json"))
	return err == nil
}

func (s *LogShipper) now() time.Time {
	if s.Clock != nil {
		return s.Clock()
	}
	return time.Now()
}

func (s *LogShipper) init() {
	if s.shipped == nil {
		s.shipped = map[string]int64{}
		s.refused = map[string]bool{}
		s.failing = map[string]*shipFailure{}
	}
	if s.Chunk <= 0 {
		s.Chunk = 512 << 10
	}
}

func (s *LogShipper) Sweep(ctx context.Context) {
	s.mu.Lock()
	s.init()
	keep := s.Keep
	if keep == 0 {
		keep = defaultLogKeep
	}
	var reports []func()
	matches, _ := filepath.Glob(filepath.Join(s.Dir, "*.log"))
	for _, path := range matches {
		name := filepath.Base(path)
		if !strings.HasSuffix(name, ".stdout.log") && !strings.HasSuffix(name, ".stderr.log") {
			continue
		}
		info, statErr := os.Stat(path)
		old := statErr == nil && s.now().Sub(info.ModTime()) > keep
		if s.refused[name] {
			if old && os.Remove(path) == nil {
				delete(s.refused, name)
			}
			continue
		}
		err, report := s.ship(ctx, path, name)
		if report != nil {
			reports = append(reports, report)
		}
		if err != nil && unreachable(err) {
			break
		}
		if err == nil && old && s.shipped[name] == info.Size() && !s.running(name) && os.Remove(path) == nil {
			delete(s.shipped, name)
		}
	}
	s.mu.Unlock()
	for _, report := range reports {
		report()
	}
}

func (s *LogShipper) ShipAttempt(ctx context.Context, attemptID string) error {
	for !s.mu.TryLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	s.init()
	var first error
	var reports []func()
	for _, stream := range []string{"stdout", "stderr"} {
		name := attemptID + "." + stream + ".log"
		path := filepath.Join(s.Dir, name)
		if _, err := os.Stat(path); err != nil || s.refused[name] {
			continue
		}
		err, report := s.ship(ctx, path, name)
		if report != nil {
			reports = append(reports, report)
		}
		if err != nil && first == nil {
			first = err
		}
	}
	s.mu.Unlock()
	for _, report := range reports {
		report()
	}
	return first
}

func (s *LogShipper) ship(ctx context.Context, path, name string) (error, func()) {
	err := s.shipFile(ctx, path, name)
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, api.ErrForbidden) {
		s.refused[name] = true
		delete(s.failing, name)
		fmt.Fprintf(os.Stderr, "kairo agent: not shipping %s: %v\n", name, err)
		return err, nil
	}
	if ctx.Err() != nil {
		return err, nil
	}
	return err, s.track(ctx, name, err)
}

func (s *LogShipper) track(ctx context.Context, name string, err error) func() {
	now := s.now()
	reportAfter := s.ReportAfter
	if reportAfter == 0 {
		reportAfter = 30 * time.Second
	}
	attemptID, _ := strings.CutSuffix(name, ".log")
	attemptID, stream, _ := strings.Cut(attemptID, ".")
	f := s.failing[name]
	if err != nil {
		if f == nil {
			f = &shipFailure{since: now}
			s.failing[name] = f
			fmt.Fprintf(os.Stderr, "kairo agent: ship %s: %v (retrying)\n", name, err)
		}
		f.err = err.Error()
		if !f.reported && now.Sub(f.since) >= reportAfter {
			problem := store.LogProblem{Problem: store.LogForwardFailed, Stream: stream, Detail: f.err + " (retrying)"}
			return func() {
				if s.Client.RecordAttemptLogProblem(ctx, attemptID, problem) == nil {
					s.mu.Lock()
					if s.failing[name] == f {
						f.reported = true
					}
					s.mu.Unlock()
				}
			}
		}
		return nil
	}
	if f == nil {
		return nil
	}
	if !f.reported && now.Sub(f.since) < reportAfter {
		delete(s.failing, name)
		fmt.Fprintf(os.Stderr, "kairo agent: ship %s: caught up\n", name)
		return nil
	}
	problem := store.LogProblem{Problem: store.LogForwardFailed, Stream: stream, Resolved: true,
		Detail: fmt.Sprintf("%s; caught up after %s", f.err, now.Sub(f.since).Round(time.Second))}
	return func() {
		if s.Client.RecordAttemptLogProblem(ctx, attemptID, problem) != nil {
			return
		}
		s.mu.Lock()
		if s.failing[name] == f {
			delete(s.failing, name)
		}
		s.mu.Unlock()
		fmt.Fprintf(os.Stderr, "kairo agent: ship %s: caught up\n", name)
	}
}

func (s *LogShipper) shipFile(ctx context.Context, path, name string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	offset, known := s.shipped[name]
	if !known {
		size, err := s.Client.appendLog(ctx, name, 0, nil)
		if err != nil {
			return err
		}
		offset = size
		s.shipped[name] = offset
	}
	buf := make([]byte, s.Chunk)
	for offset < info.Size() {
		n, err := f.ReadAt(buf, offset)
		if n == 0 {
			if err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			break
		}
		size, err := s.Client.appendLog(ctx, name, offset, buf[:n])
		var gap *GapError
		if errors.As(err, &gap) {
			offset = gap.Size
			s.shipped[name] = offset
			continue
		}
		if err != nil {
			return err
		}
		offset = size
		s.shipped[name] = offset
	}
	return nil
}

func (c *Client) FetchSource(ctx context.Context, id, file string, w io.Writer) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/api/agent/sources/"+url.PathEscape(id)+"/"+url.PathEscape(file), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		var e struct {
			Error string `json:"error"`
			Code  string `json:"code"`
		}
		_ = json.Unmarshal(raw, &e)
		if sentinel := api.ErrorForCode(e.Code); sentinel != nil {
			return fmt.Errorf("%w: %s", sentinel, e.Error)
		}
		return &Error{Status: resp.StatusCode, Message: e.Error}
	}
	_, err = io.Copy(w, resp.Body)
	return err
}

func (c *Client) SyncFabric(ctx context.Context, nodeID string, self store.FabricSelf) (store.FabricView, error) {
	view, err := do(ctx, c, agentops.FabricSync, agentops.FabricSyncRequest{NodeID: nodeID, FabricSelf: self})
	var refused *Error
	if len(self.DataLinks) > 0 && errors.As(err, &refused) && strings.Contains(refused.Message, `unknown field "data_links"`) {
		self.DataLinks = nil
		return do(ctx, c, agentops.FabricSync, agentops.FabricSyncRequest{NodeID: nodeID, FabricSelf: self})
	}
	return view, err
}

func (c *Client) ReportFabricLinks(ctx context.Context, nodeID string, report store.FabricLinksReport) error {
	return done(ctx, c, agentops.FabricLinksSaid, agentops.FabricLinksRequest{NodeID: nodeID, FabricLinksReport: report})
}
