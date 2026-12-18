package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"kairo/internal/agentclient"
	"kairo/internal/config"
	"kairo/internal/datalink"
	"kairo/internal/dbcheck"
	"kairo/internal/executor"
	"kairo/internal/fabric"
	"kairo/internal/incusproject"
	"kairo/internal/machine"
	"kairo/internal/processidentity"
	"kairo/internal/provider"
	"kairo/internal/store"
	"kairo/internal/store/selectors"
	"kairo/internal/thinpool"
	"kairo/internal/tlsutil"
)

var _ interface {
	executor.SourceFetcher
	executor.SourceKeeper
} = (*agentclient.Client)(nil)

func agentCommand(args []string) error {
	if len(args) > 0 && args[0] == "setup" {
		return agentSetup(args[1:])
	}
	fs := newFlags("agent")
	configPath := fs.String("config", "", "agent TOML configuration")
	positional, err := parseFlags(fs, leafArgs(args))
	if err != nil {
		return err
	}
	if *configPath == "" || len(positional) != 0 {
		return usageError("agent requires --config AGENT.toml and no arguments")
	}
	cfg, err := config.LoadAgent(*configPath)
	if err != nil {
		return fmt.Errorf("load agent config: %w", err)
	}
	if err = os.MkdirAll(cfg.LogDirectory, 0o755); err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)
	var caPEM []byte
	apiCA := ""
	if cfg.CAFile != "" {
		if caPEM, err = os.ReadFile(cfg.CAFile); err != nil {
			return fmt.Errorf("read ca_file: %w", err)
		}
		if apiCA, err = tlsutil.CAEnv(caPEM); err != nil {
			return fmt.Errorf("ca_file %s: %w", cfg.CAFile, err)
		}
	}
	tlsConfig, err := tlsutil.ClientConfig(caPEM)
	if err != nil {
		return err
	}
	client := agentclient.New(cfg.ServerURL, cfg.Token, tlsConfig)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	providerSet := map[string]provider.Provider{}
	registered := make([]agentclient.Provider, 0, len(cfg.Providers))
	o := cfg.OwnerUse
	owner := &provider.OwnerUse{Disabled: o.Disabled, KairoFirst: o.KairoFirst, GPUSMPercent: o.GPUSMPercent, GPUSMPercentPresent: o.GPUSMPercentPresent, CPUPercent: o.CPUPercent,
		CPUPercentPresent: o.CPUPercentPresent, RAMFreeBytes: o.RAMFreeMiB << 20, RAMFreeBytesPresent: o.RAMFreeMiBPresent << 20, InputFile: o.InputFile,
		IgnoreGames: o.IgnoreGames, GamePaths: o.GamePaths, IgnoreGamePaths: o.IgnoreGamePaths}
	for _, p := range cfg.Providers {
		ttl := provider.ObservationTTL(p.Kind, time.Duration(p.ObservationTTLSeconds)*time.Second, time.Duration(cfg.ObservationIntervalSeconds)*time.Second)
		switch p.Kind {
		case "nvidia":
			providerSet[p.ID] = &provider.NVIDIA{ProviderID: p.ID, NodeID: cfg.Node.ID, TTL: ttl, Owner: owner}
		case "host":
			providerSet[p.ID] = &provider.Host{ProviderID: p.ID, NodeID: cfg.Node.ID, TTL: ttl, Owner: owner}
		case "filesystem":
			providerSet[p.ID] = &provider.Filesystem{ProviderID: p.ID, NodeID: cfg.Node.ID, Filesystems: p.Filesystems, ThinPools: p.ThinPools, TTL: ttl}
		default:
			return fmt.Errorf("unsupported provider kind %q", p.Kind)
		}
		registered = append(registered, agentclient.Provider{ID: p.ID, Kind: p.Kind})
	}
	if cfg.ContainerPrefix != "" {
		if err := executor.ValidContainerPrefix(cfg.ContainerPrefix); err != nil {
			return err
		}
		executor.ContainerPrefix = cfg.ContainerPrefix
	}
	if runtime.GOOS == "linux" && os.Geteuid() != 0 {
		thinpool.ReadFromHostHealth(true)
		provider.ReadDisksFromHostHealth(true)
	}
	if cfg.IncusProject != "" {
		if err := incusproject.Valid(cfg.IncusProject); err != nil {
			return err
		}
		incusproject.Name = cfg.IncusProject
	}
	processidentity.SetContainerNames(incusproject.Name, executor.ContainerPrefix)
	var fab *fabric.Manager
	packAddr := cfg.Packs.Addr
	var bootstrap *agentclient.Client
	var fabricDial, daemonDial func(ctx context.Context, network, addr string) (net.Conn, error)
	var md *fabric.ManagementDialer
	if cfg.Fabric.Enabled {
		if cfg.Fabric.BootstrapURL != "" {
			bootstrap = agentclient.New(cfg.Fabric.BootstrapURL, cfg.Token, tlsConfig)
		}
		fab = &fabric.Manager{Interface: cfg.Fabric.Interface, ListenPort: cfg.Fabric.ListenPort, KeyFile: cfg.Fabric.KeyFile, Endpoints: cfg.Fabric.Endpoints, Logger: logger, DataLinks: cfg.Links(),
			Sync: func(ctx context.Context, self store.FabricSelf) (store.FabricView, error) {
				view, err := client.SyncFabric(ctx, cfg.Node.ID, self)
				if err != nil && bootstrap != nil {
					if v, berr := bootstrap.SyncFabric(ctx, cfg.Node.ID, self); berr == nil {
						return v, nil
					}
				}
				return view, err
			},
			Report: func(ctx context.Context, report store.FabricLinksReport) error {
				return client.ReportFabricLinks(ctx, cfg.Node.ID, report)
			}}
		if fabricDial = fab.Dialer(); fabricDial != nil {
			client.DialWith(fabricDial)
		} else if u, err := url.Parse(cfg.ServerURL); err == nil && u.Hostname() != "" {
			port := u.Port()
			if port == "" {
				port = "443"
			}
			md = fab.PreferManagement(u.Hostname(), port, tlsConfig)
			client.DialWith(md.Dial)
			daemonDial = md.Dial
			md.OnMove(client.Reconnect)
			go func() {
				tick := time.NewTicker(30 * time.Second)
				defer tick.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-tick.C:
						md.Check(ctx)
					}
				}
			}()
		}
		if _, port, err := net.SplitHostPort(cfg.Packs.Listen); err == nil && fabric.HostReached() {
			fab.ProbePort, _ = strconv.Atoi(port)
		}
		if fab.RelayFrom, fab.RelayTo, err = config.ParseRelayPorts(cfg.Fabric.RelayPorts); err != nil {
			return err
		}
		prefix := cfg.ContainerPrefix
		if prefix == "" {
			prefix = executor.DefaultContainerPrefix
		}
		fab.Routing, fab.NodeID, fab.Names, fab.RouterName = cfg.Fabric.FabricRouting(), cfg.Node.ID, cfg.Fabric.Names, prefix+"frr"
		fab.AttemptPrefix = prefix + "att-"
		fab.Metered = cfg.Fabric.Metered
		fab.Reach = apiReach(ctx, cfg.ServerURL)
		executor.TransferObserved = func(addr string, _ net.Conn, bytes int64, took time.Duration) { fab.Received(addr, bytes, took) }
		if err := fab.Restore(ctx); err != nil {
			logger.Warn("fabric not restored", "error", err)
		}
		address := fabric.KnownAddress(cfg.Fabric.KeyFile)
		if err := fab.Once(ctx); err != nil {
			logger.Warn("fabric not set up before registration (set up after it)", "error", err)
		} else {
			address = fab.Address()
		}
		if packAddr == "" && address != "" && cfg.Packs.Listen != "" && fabric.HostReached() {
			if _, port, err := net.SplitHostPort(cfg.Packs.Listen); err == nil {
				packAddr = net.JoinHostPort(address, port)
			}
		}
	}
	executors := make([]store.Executor, 0, len(cfg.Executors))
	for _, e := range cfg.Executors {
		labels, err := e.Attributes()
		if err != nil {
			return err
		}
		if packAddr != "" {
			if _, ok := labels["pack_addr"]; !ok {
				labels["pack_addr"] = packAddr
			}
		}
		if e.Kind == config.KindIncus && len(cfg.Secrets) > 0 {
			labels[selectors.SecretsAttribute] = cfg.SecretNames()
		}
		if e.Kind == config.KindIncus && runtime.GOOS == "linux" {
			labels[selectors.SecretDeliveryAttribute] = selectors.SecretDeliveryTmpfs
		}
		attrs, _ := json.Marshal(labels)
		executors = append(executors, store.Executor{ID: e.ID, NodeID: cfg.Node.ID, Kind: e.Kind, Attributes: attrs, Enabled: e.Enabled == nil || *e.Enabled, SnapshotChains: true, SnapshotLandings: true})
	}
	attributes := config.NodeAttributes(cfg.Node.Labels)
	if v := systemVolume(); v != "" {
		attributes[machine.SystemVolumeAttribute] = v
	}
	var filesystems []string
	for _, p := range cfg.Providers {
		filesystems = append(filesystems, p.Filesystems...)
	}
	if unowned := unownedFilesystems(filesystems); len(unowned) > 0 {
		attributes[machine.UnownedFilesystemsAttribute] = strings.Join(unowned, ",")
		logger.Info("filesystems that cannot keep a file's owner hold no attempt's output", "filesystems", unowned)
	}
	nodeAttrs, _ := json.Marshal(attributes)
	node := store.Node{ID: cfg.Node.ID, Name: cfg.Node.Name, OS: cfg.Node.OS, Architecture: cfg.Node.Architecture, Attributes: nodeAttrs, Enabled: true}

	ours := map[string]bool{}
	for _, e := range executors {
		ours[e.ID] = e.Enabled
	}
	records, lost, removed := executor.AdoptableAndLost(cfg.LogDirectory, ours, logger)
	kinds := map[string]string{}
	for _, e := range executors {
		kinds[e.ID] = e.Kind
	}
	absent := executor.ConfirmAbsent(ctx, kinds, lost, logger)
	var adopted, onNode, lostHere []string
	for delay := time.Second; ; delay = min(2*delay, 30*time.Second) {
		answer, regErr := client.RegisterAdopting(ctx, node, executors, registered, executor.Adopted(records), absent)
		if regErr != nil && bootstrap != nil {
			if a, err := bootstrap.RegisterAdopting(ctx, node, executors, registered, executor.Adopted(records), absent); err == nil {
				logger.Info("registered at the fabric's bootstrap address", "server_url_error", regErr)
				answer, regErr = a, nil
				if fab != nil {
					if err := fab.Once(ctx); err != nil {
						logger.Warn("fabric not set up after registration (set up later)", "error", err)
					}
				}
			}
		}
		adopted, onNode, lostHere = answer.Adopted, answer.NodeExecutors, answer.NodeAttempts
		if regErr == nil {
			executor.ForgetAbsent(cfg.LogDirectory, absent)
			for id, n := range answer.StaleLeases {
				if n > 0 {
					logger.Warn("executor has stale leases pending reconciliation", "executor_id", id, "count", n)
				}
			}
			break
		}
		logger.Warn("agent registration failed; retrying", "server", cfg.ServerURL, "error", regErr)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	logger.Info("agent registered", "node_id", cfg.Node.ID, "server", cfg.ServerURL, "executors", len(executors))
	if cfg.ObserveOnly {
		for _, r := range removed {
			logger.Warn("attempt record of an executor no longer in this agent's config: not stopped, as this agent only observes", "attempt_id", r.AttemptID, "executor_id", r.ExecutorID)
		}
	} else {
		executor.StopRemoved(ctx, client, cfg.LogDirectory, logger, removed, cfg.Node.ID, onNode, lostHere)
	}
	if !cfg.ObserveOnly {
		go (&hostDeclaration{client: client, nodeID: cfg.Node.ID, path: declarationPath(*configPath), logger: logger}).run(ctx)
	}
	if fab != nil {
		go fab.Run(ctx)
	}

	errCh := make(chan error, 2+len(cfg.Executors))
	shipper := &agentclient.LogShipper{Client: client, Dir: cfg.LogDirectory}
	go func() {
		if err := shipper.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errCh <- err
		}
	}()
	packDial := fabricDial
	if packDial == nil {
		packDial = daemonDial
	}
	if len(cfg.DataLinks) > 0 {
		links := &datalink.Dialer{Links: cfg.Links(), TLS: tlsConfig, Next: packDial, Logger: logger}
		if fab != nil {
			links.NodeAt = fab.NodeAt
			executor.TransferObserved = func(addr string, conn net.Conn, bytes int64, took time.Duration) {
				if !datalink.Over(conn) {
					fab.Received(addr, bytes, took)
				}
			}
		}
		packDial = links.Dial
		go (&datalink.Keeper{Node: cfg.Node.ID, Links: cfg.Links(), Logger: logger}).Run(ctx)
	}
	packClient := executor.PackHTTPClient(tlsConfig, packDial)
	if md != nil {
		md.OnMove(packClient.CloseIdleConnections)
	}
	var running []*executor.Local
	for _, configured := range cfg.Executors {
		if configured.Enabled != nil && !*configured.Enabled {
			continue
		}
		exec := executor.NewLocal(configured.ID, client, cfg.LogDirectory, logger)
		exec.PackClient = packClient
		running = append(running, exec)
		exec.APIURL = cfg.ServerURL
		exec.APICA = apiCA
		exec.NodeID = cfg.Node.ID
		exec.Kind = configured.Kind
		exec.Attributes = configured.Labels
		exec.ObserveOnly = cfg.ObserveOnly
		exec.ObservationInterval = time.Duration(cfg.ObservationIntervalSeconds) * time.Second
		exec.MinLogFreeBytes = int64(cfg.LogMinFreeMiB) << 20
		exec.FlushLogs = shipper.ShipAttempt
		exec.Providers = providerSet
		if fab != nil && fab.Routing {
			exec.Segments = fab.EnsureSegment
			exec.ServesNames = fab.ServesNames
		}
		exec.HFTokenFile = cfg.HFTokenFile
		if configured.Kind == config.KindWSLC && !cfg.ObserveOnly {
			for _, p := range providerSet {
				if host, ok := p.(*provider.Host); ok {
					host.SetGuestHeld(exec.GuestHeld)
					host.SetGuestMemory(exec.GuestMemory)
				}
			}
		}
		if configured.Kind == config.KindIncus {
			exec.Secrets = cfg.Secrets
			if os.Geteuid() != 0 {
				logger.Info("incus image cache expiry left to kairo agent setup: an agent that is not root does not set the server's configuration", "executor", configured.ID, "days", configured.ImageCache())
			} else if err := executor.SetImageCacheDays(ctx, configured.ImageCache()); err != nil {
				logger.Warn("incus image cache expiry not set", "executor", configured.ID, "error", err)
			}
		}
		exec.Adopt(records, adopted)
		exec.StopLost(lost, absent)
		go func() {
			if err := exec.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- err
			}
		}()
	}
	ticking := append([]*executor.Local(nil), running...)
	if len(running) == 0 && len(providerSet) > 0 {
		observer := executor.NewLocal(cfg.Node.ID, client, cfg.LogDirectory, logger)
		ticking = append(ticking, observer)
		observer.NodeID = cfg.Node.ID
		observer.ObserveOnly = true
		observer.ObservationInterval = time.Duration(cfg.ObservationIntervalSeconds) * time.Second
		observer.Providers = providerSet
		go func() {
			if err := observer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- err
			}
		}()
	}
	if cfg.Packs.Listen != "" {
		cert, err := tls.LoadX509KeyPair(cfg.Packs.CertFile, cfg.Packs.KeyFile)
		if err != nil {
			return fmt.Errorf("packs certificate: %w", err)
		}
		packs := &executor.PackServer{Store: client, NodeID: cfg.Node.ID, Executors: running, Logger: logger, NoBench: cfg.ObserveOnly}
		if fab != nil {
			packs.FabricPeer = fab.OnFabric
		}
		server := executor.PackHTTPServer(cfg.Packs.Listen, cert, packs)
		go func() {
			if err := server.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- fmt.Errorf("pack server: %w", err)
			}
		}()
		if fabricDial != nil {
			go servePacksOnFabric(ctx, fab, server, cfg.Packs.Listen, logger)
		}
		go func() {
			<-ctx.Done()
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = server.Shutdown(shutdown)
		}()
		logger.Info("pack server listening", "listen", cfg.Packs.Listen, "addr", cfg.Packs.Addr)
	}
	if !cfg.ObserveOnly {
		go runNetBenches(ctx, client, cfg.Node.ID, cfg.CAFile, logger)
	}
	if check := (dbcheck.Config{Container: cfg.Database.Container, DataDirectory: cfg.Database.DataDirectory, Database: cfg.Database.Name, Bin: cfg.Database.PGBin}); check.Enabled() {
		go runDatabaseChecks(ctx, client, check, cfg.Node.ID, cfg.Database.Interval(), logger)
	}
	if path := os.Getenv(aliveFileEnv); path != "" {
		go keepAlive(ctx, path, aliveEvery, aliveWindow, func() time.Time { return oldestProgress(ticking) }, logger)
	}
	select {
	case <-ctx.Done():
		shipper.SweepLast()
		return nil
	case err := <-errCh:
		return err
	}
}

const (
	aliveFileEnv = "KAIRO_AGENT_ALIVE"
	aliveEvery   = 30 * time.Second
	aliveWindow  = 15 * time.Minute
)

func oldestProgress(ticking []*executor.Local) time.Time {
	oldest := time.Now()
	for _, e := range ticking {
		if at := e.LastProgress(); at.Before(oldest) {
			oldest = at
		}
	}
	return oldest
}

func keepAlive(ctx context.Context, path string, every, window time.Duration, lastTick func() time.Time, logger *slog.Logger) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	m := &aliveMarker{path: path, window: window, lastTick: lastTick, logger: logger}
	for {
		m.mark()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type aliveMarker struct {
	path           string
	window         time.Duration
	lastTick       func() time.Time
	logger         *slog.Logger
	quiet, failing bool
}

func (m *aliveMarker) mark() {
	if since := time.Since(m.lastTick()); since < m.window {
		err := replaceFile(m.path, []byte(fmt.Sprintf("%d %s\n", os.Getpid(), time.Now().UTC().Format(time.RFC3339))))
		if err != nil && !m.failing {
			m.logger.Warn("agent alive file not written", "path", m.path, "error", err)
		}
		if m.quiet {
			m.logger.Info("agent shows progress again: marking it alive", "path", m.path)
		}
		m.quiet, m.failing = false, err != nil
	} else if !m.quiet {
		m.logger.Warn("agent shows no progress: no longer marking it alive", "path", m.path, "last_progress_seconds_ago", since.Seconds())
		m.quiet = true
	}
}

func replaceFile(path string, body []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+"-*.partial")
	if err != nil {
		return err
	}
	_, err = f.Write(body)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

func apiReach(ctx context.Context, u string) []netip.AddrPort {
	parsed, err := url.Parse(u)
	if err != nil || parsed.Hostname() == "" {
		return nil
	}
	port := parsed.Port()
	if port == "" {
		port = "443"
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return nil
	}
	addrs := []netip.Addr{}
	if a, err := netip.ParseAddr(parsed.Hostname()); err == nil {
		addrs = append(addrs, a)
	} else if found, err := net.DefaultResolver.LookupNetIP(ctx, "ip", parsed.Hostname()); err == nil {
		addrs = found
	}
	var out []netip.AddrPort
	for _, a := range addrs {
		out = append(out, netip.AddrPortFrom(a.Unmap(), uint16(n)))
	}
	return out
}

func servePacksOnFabric(ctx context.Context, fab *fabric.Manager, server *http.Server, listen string, logger *slog.Logger) {
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return
	}
	said := ""
	for {
		if address := fab.Address(); address != "" {
			addr := net.JoinHostPort(address, port)
			ln, err := fab.Listen(ctx, addr)
			if err == nil {
				logger.Info("pack server listening on the fabric", "addr", addr)
				said = ""
				err = server.ServeTLS(ln, "", "")
				ln.Close()
				if errors.Is(err, http.ErrServerClosed) {
					return
				}
			}
			if msg := err.Error(); msg != said {
				logger.Warn("pack server not listening on the fabric (tried again)", "addr", addr, "error", err)
				said = msg
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func agentSetup(args []string) error {
	fs := newFlags("agent setup")
	configPath := fs.String("config", "", "agent TOML configuration")
	owner := fs.String("user", "root", "the user the agent runs as, who owns the tmpfs of its delivered secrets")
	positional, err := parseFlags(fs, leafArgs(args))
	if err != nil {
		return err
	}
	if *configPath == "" || len(positional) != 0 {
		return usageError("agent setup requires --config AGENT.toml and no arguments")
	}
	cfg, err := config.LoadAgent(*configPath)
	if err != nil {
		return fmt.Errorf("load agent config: %w", err)
	}
	u, err := user.Lookup(*owner)
	if err != nil {
		return err
	}
	uid, uidErr := strconv.Atoi(u.Uid)
	gid, gidErr := strconv.Atoi(u.Gid)
	if uidErr != nil || gidErr != nil {
		return fmt.Errorf("user %s: uid %q and gid %q are not numbers", *owner, u.Uid, u.Gid)
	}
	setup := executor.HostSetup{OwnerUID: uid, OwnerGID: gid}
	for _, e := range cfg.Executors {
		if e.Kind == config.KindIncus && (e.Enabled == nil || *e.Enabled) {
			setup.Incus = true
		}
	}
	path := declarationPath(*configPath)
	_, d, readError, present := readDeclaration(path, cfg.Node.ID)
	if readError != "" {
		return fmt.Errorf("%s: %s", path, readError)
	}
	if !present && setup.Incus {
		return fmt.Errorf("%s is missing: the stores of this node, among them the one its containers go on, are not known here, so no pool would be made", path)
	}
	if present && d != nil {
		setup.Stores = d.Stores
	}
	lines, err := executor.SetUpHost(context.Background(), setup)
	for _, line := range lines {
		fmt.Println(line)
	}
	return err
}
