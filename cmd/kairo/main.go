package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"kairo/internal/api"
	"kairo/internal/config"
	"kairo/internal/executor"
	"kairo/internal/fabric"
	"kairo/internal/hwpolicy"
	"kairo/internal/secfile"
	"kairo/internal/store"
	"kairo/internal/store/dbtx"
	"kairo/internal/tlsutil"
)

func main() {
	executor.RunHelper(os.Args)
	if len(os.Args) > 1 && os.Args[1] == fabric.LinkArg {
		if err := fabric.LinkCommand(context.Background(), os.Args[2:], os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "kairo:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if err := run(os.Args[1:]); err != nil {
		reportError(os.Stderr, err)
		os.Exit(exitCode(err))
	}
}

func run(args []string) error {
	err := runCommand(args)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	return err
}

func runCommand(args []string) error {
	if len(args) == 0 {
		return usage()
	}
	if isHelpArg(args[0]) {
		return helpCommand(args[1:])
	}
	if c := findCommand(args[0]); c != nil {
		return c.run(args[1:])
	}
	return unknownCommand(nil, args[0])
}

func usage() error {
	return &cliError{code: exitUsage, msg: topUsage(), raw: true}
}

func leafArgs(args []string) []string {
	if len(args) > 0 && args[0] == "help" {
		return []string{"--help"}
	}
	return args
}

func serve(args []string) error {
	fs := newFlags("serve")
	configPath := fs.String("config", "", "daemon TOML configuration")
	positional, err := parseFlags(fs, leafArgs(args))
	if err != nil {
		return err
	}
	if *configPath == "" || len(positional) != 0 {
		return usageError("serve requires --config DAEMON.toml and no arguments")
	}
	daemonConfig, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if err := secfile.RestrictExisting(daemonConfig.DatabasePasswordFile); err != nil {
		return fmt.Errorf("restrict the database password file to its owner: %w", err)
	}
	dsn, err := daemonConfig.Database()
	if err != nil {
		return err
	}
	st, err := store.Open(dsn)
	if err != nil {
		return fmt.Errorf("open the database: %w", err)
	}
	defer st.Close()
	if daemonConfig.SecretsKeyFile != "" {
		if err := secfile.Restrict(daemonConfig.SecretsKeyFile); err != nil {
			return fmt.Errorf("restrict the secrets key file to its owner: %w", err)
		}
		body, err := os.ReadFile(daemonConfig.SecretsKeyFile)
		if err != nil {
			return fmt.Errorf("secrets_key_file: %w", err)
		}
		key, err := store.ParseSecretKey(body)
		if err != nil {
			return fmt.Errorf("secrets_key_file: %w", err)
		}
		st.SetSecretKey(key)
	}
	policy := st.SchedulingPolicy()
	if daemonConfig.Scheduler.DiskMinFreeBytes != nil {
		policy.DiskMinFreeBytes = *daemonConfig.Scheduler.DiskMinFreeBytes
	}
	policy.GangSegmentPrefix = daemonConfig.Fabric.SegmentPrefix
	policy.RAMSettle = store.DefaultRAMSettle
	policy.GPUMinComputeCapability = daemonConfig.Scheduler.GPUMinComputeCapability
	st.SetSchedulingPolicy(policy)
	st.SetPassThrottle(2 * time.Second)
	st.SetAttemptsOffLAN(daemonConfig.Fabric.OffLAN)
	scrubEvery, err := daemonConfig.Data.ScrubEvery()
	if err != nil {
		return err
	}
	confineFrom, err := daemonConfig.Data.ConfineTime()
	if err != nil {
		return err
	}
	runSnapshotEvery, err := daemonConfig.Data.RunSnapshotEvery()
	if err != nil {
		return err
	}
	evictionPolicy, err := daemonConfig.Data.EvictionMode()
	if err != nil {
		return err
	}
	evictionHalfLife, err := daemonConfig.Data.EvictionHalfLifeDuration()
	if err != nil {
		return err
	}
	st.SetDataPolicy(store.DataPolicy{
		ScrubInterval:                  scrubEvery,
		ScrubBytesPerDay:               daemonConfig.Data.ScrubBytesPerDay,
		ConfineFrom:                    confineFrom,
		RunSnapshotInterval:            runSnapshotEvery,
		Replicas:                       daemonConfig.Data.Replicas,
		EvictionPolicy:                 evictionPolicy,
		EvictionHalfLife:               evictionHalfLife,
		ReleaseCheckpointWallsOnOutput: daemonConfig.Data.ReleaseCheckpointWallsOnOutput,
		CASThresholdBytes:              daemonConfig.Data.CASThresholdBytes,
	})
	st.SetThermalPolicy(store.ThermalPolicy{DiskHotC: daemonConfig.Thermal.DiskHotC, DiskCoolC: daemonConfig.Thermal.DiskCoolC, GPUPowerPct: daemonConfig.Thermal.GPUPowerPct})
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slowStatements := make(chan dbtx.SlowStatement, 64)
	go func() {
		for s := range slowStatements {
			logger.Warn("slow statement under the writer lock", "holder", s.Holder, "seconds", s.Took.Seconds(), "sql", s.SQL, "error", s.Error)
		}
	}()
	st.OnSlowLockedStatement(func(s dbtx.SlowStatement) {
		select {
		case slowStatements <- s:
		default:
		}
	})
	slog.SetDefault(logger)
	attributes, _ := json.Marshal(config.NodeAttributes(daemonConfig.Node.Labels))
	if err := st.UpsertNode(context.Background(), store.Node{ID: daemonConfig.Node.ID, Name: daemonConfig.Node.Name, OS: daemonConfig.Node.OS, Architecture: daemonConfig.Node.Architecture, Attributes: attributes, Enabled: true}); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx = st.WithRoomsCache(st.WithGrowthCache(ctx))
	var served servedNames
	if f := daemonConfig.Fabric; f.Prefix != "" && f.Join {
		keyFile, iface, port := f.KeyFile, f.Interface, f.ListenPort
		if keyFile == "" {
			keyFile = filepath.Join(filepath.Dir(*configPath), "fabric.key")
		}
		if iface == "" {
			iface = fabric.DefaultInterface
		}
		if port == 0 {
			port = fabric.DefaultListenPort
		}
		fab := &fabric.Manager{Interface: iface, ListenPort: port, KeyFile: keyFile, Endpoints: f.Endpoints, Logger: logger, Routing: f.Routing, NodeID: daemonConfig.Node.ID, RouterName: "kairo-frr",
			Sync: func(ctx context.Context, self store.FabricSelf) (store.FabricView, error) {
				return st.SyncFabric(ctx, daemonConfig.Node.ID, store.FabricPlan{Prefix: f.Prefix, ASN: f.ASN, VXLANPort: f.VXLANPort, SegmentPrefix: f.SegmentPrefix, ServicePolicy: f.ServicePolicy, Stun: f.Stun, Networks: fabricNetworks(f.Networks), DaemonNode: daemonRouting(daemonConfig), Reflectors: f.Reflectors}, self)
			},
			Report: func(ctx context.Context, report store.FabricLinksReport) error {
				return st.RecordFabricLinks(ctx, daemonConfig.Node.ID, report)
			}}
		if host, port, err := net.SplitHostPort(daemonConfig.Listen); err == nil {
			fab.ProbePort, _ = strconv.Atoi(port)
			wildcard := host == "" || host == "0.0.0.0" || host == "::"
			if daemonRouting(daemonConfig) != "" {
				fab.Daemon = true
				apiPort := 0
				if fab.ProbePort > 0 && wildcard {
					apiPort = fab.ProbePort
					fab.HostPorts = []int{apiPort}
				}
				st.SetDaemonAPI(daemonConfig.Node.ID, apiPort, func(address string) bool {
					return served.covers(address) && fab.APIReady(address)
				})
			}
		}
		if fab.RelayFrom, fab.RelayTo, err = config.ParseRelayPorts(f.RelayPorts); err != nil {
			return err
		}
		go fab.Run(ctx)
	}
	defer stop()
	pgDump := daemonConfig.PGDump
	if pgDump == "" {
		pgDump = "pg_dump"
	}
	controlFiles := []string{daemonConfig.TLSCertFile, daemonConfig.TLSCAFile}
	if config.HasPassword(daemonConfig.DatabaseURL) {
		logger.Warn("database_url holds a password: the configuration is left out of control snapshots (keep the password in database_password_file)")
	} else {
		controlFiles = append([]string{*configPath}, controlFiles...)
	}
	if daemonConfig.Fabric.Prefix != "" {
		if _, err := store.ParseFabricPrefix(daemonConfig.Fabric.Prefix); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(daemonConfig.TempDirectory, 0o700); err != nil {
		logger.Warn("temp_directory not made", "directory", daemonConfig.TempDirectory, "error", err)
	}
	controlTemp := daemonTempDirectory(daemonConfig.TempDirectory, daemonConfig.Listen, logger)
	if controlTemp != "" {
		defer os.RemoveAll(controlTemp)
	}
	var serviceCA []byte
	if daemonConfig.TLS() {
		if serviceCA, err = os.ReadFile(daemonConfig.TLSCAFile); err != nil {
			return fmt.Errorf("read TLS CA: %w", err)
		}
	}
	apiServer := &api.Server{Store: st, ObserveOnly: daemonConfig.ObserveOnly, CentralRoom: !daemonConfig.ObserveOnly, LogDirectory: daemonConfig.LogDirectory, SourceDirectory: daemonConfig.SourceDirectory, TempDirectory: controlTemp, Logger: logger, ServiceCA: serviceCA,
		FabricPrefix: daemonConfig.Fabric.Prefix, FabricASN: daemonConfig.Fabric.ASN, FabricVXLANPort: daemonConfig.Fabric.VXLANPort,
		FabricSegmentPrefix: daemonConfig.Fabric.SegmentPrefix, FabricServicePolicy: daemonConfig.Fabric.ServicePolicy, FabricStun: daemonConfig.Fabric.Stun, FabricNetworks: fabricNetworks(daemonConfig.Fabric.Networks), FabricDaemonNode: daemonRouting(daemonConfig), FabricReflectors: daemonConfig.Fabric.Reflectors,
		DumpDatabase: func(ctx context.Context, w io.Writer) error { return pgDumpTo(ctx, pgDump, dsn, w) }, ControlFiles: controlFiles}
	handler := apiServer.Handler()
	server := &http.Server{
		Addr:              daemonConfig.Listen,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          tlsutil.ServerErrorLog(),
		BaseContext:       func(net.Listener) context.Context { return st.WithRoomsCache(st.WithGrowthCache(context.Background())) },
	}
	if daemonConfig.TLS() {
		cert, err := tls.LoadX509KeyPair(daemonConfig.TLSCertFile, daemonConfig.TLSKeyFile)
		if err != nil {
			return fmt.Errorf("load TLS certificate: %w", err)
		}
		server.TLSConfig = tlsutil.ServerConfig()
		server.TLSConfig.Certificates = []tls.Certificate{cert}
		served.set(cert)
		caPEM, err := os.ReadFile(daemonConfig.TLSCAFile)
		if err != nil {
			return fmt.Errorf("read TLS CA: %w", err)
		}
		if _, err = tlsutil.CAEnv(caPEM); err != nil {
			return fmt.Errorf("TLS CA %s: %w", daemonConfig.TLSCAFile, err)
		}
		advertised, err := url.Parse(daemonConfig.AdvertiseURL)
		if err != nil {
			return err
		}
		if err := tlsutil.VerifyServer(cert, caPEM, advertised.Hostname()); err != nil {
			return fmt.Errorf("TLS certificate %s does not serve advertise_url %s with CA %s (kairo tls issue --host %s): %w", daemonConfig.TLSCertFile, daemonConfig.AdvertiseURL, daemonConfig.TLSCAFile, advertised.Hostname(), err)
		}
	}
	errCh := make(chan error, 1)
	go func() {
		logger.Info("control plane listening", "address", daemonConfig.Listen, "tls", daemonConfig.TLS(), "database", config.RedactDatabase(dsn))
		serve := server.ListenAndServe
		if daemonConfig.TLS() {
			serve = func() error { return server.ListenAndServeTLS("", "") }
		}
		if err := serve(); !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			if err := st.ReconcilePauseOperations(dbtx.WithHolder(ctx, "pause operations"), !daemonConfig.ObserveOnly); err != nil && ctx.Err() == nil {
				logger.Error("pause reconciliation failed", "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	go func() {
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		for {
			removed, err := st.PruneObservations(dbtx.WithHolder(ctx, "prune history"), store.ObservationRetention)
			if err != nil && ctx.Err() == nil {
				logger.Error("observation pruning failed", "error", err)
			} else if removed > 0 {
				logger.Info("pruned resource observations", "rows", removed)
			}
			removed, err = st.PruneDeviceSamples(dbtx.WithHolder(ctx, "prune history"), store.DeviceSampleRetention)
			if err != nil && ctx.Err() == nil {
				logger.Error("device sample pruning failed", "error", err)
			} else if removed > 0 {
				logger.Info("pruned device samples", "rows", removed)
			}
			removed, err = st.PruneHistory(dbtx.WithHolder(ctx, "prune history"), store.HistoryRetention)
			if err != nil && ctx.Err() == nil {
				logger.Error("resource history pruning failed", "error", err)
			} else if removed > 0 {
				logger.Info("pruned resource history", "rows", removed)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	checkpointEvery, err := daemonConfig.Data.CheckpointEvery()
	if err != nil {
		return err
	}
	if !daemonConfig.ObserveOnly {
		go func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for {
				commands, err := st.RequestDueCheckpoints(dbtx.WithHolder(ctx, "due checkpoints"), checkpointEvery)
				if err != nil && ctx.Err() == nil {
					logger.Error("checkpoints not requested", "error", err)
				} else if len(commands) > 0 {
					logger.Info("checkpoints requested to keep running work", "commands", len(commands), "every", checkpointEvery)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	if !daemonConfig.ObserveOnly {
		go func() {
			ticker := time.NewTicker(10 * time.Minute)
			defer ticker.Stop()
			for {
				cancelled, err := st.CancelPausedTasks(dbtx.WithHolder(ctx, "paused tasks"), time.Now())
				if err != nil && ctx.Err() == nil {
					logger.Error("tasks paused for a day not cancelled", "error", err)
				}
				for _, task := range cancelled {
					logger.Info("task cancelled after a day paused", "task", task, "after", store.PausedCancelAfter)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
		go func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for {
				outcomes, err := st.ApplyPendingDeclarations(dbtx.WithHolder(ctx, "host declarations"))
				if err != nil && ctx.Err() == nil {
					logger.Error("host declarations not tried again", "error", err)
				}
				for _, o := range outcomes {
					switch {
					case o.Applied:
						logger.Info("host declaration applied once nothing stood in its way", "node", o.NodeID)
					case o.Changed:
						logger.Warn("host declaration not applied yet", "node", o.NodeID, "problem", o.Problem)
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
		go func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for {
				removed, err := st.FinishProjectRemovals(dbtx.WithHolder(ctx, "project removals"))
				if err != nil && ctx.Err() == nil {
					logger.Error("projects being removed not removed", "error", err)
				}
				for _, project := range removed {
					logger.Info("project removed once the copies of its data were deleted", "project", project)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	if every := daemonConfig.ControlSnapshotEvery(); every > 0 && !daemonConfig.ObserveOnly {
		go func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			var thinned time.Time
			for {
				name, err := st.ControlSnapshotTask(dbtx.WithHolder(ctx, "control snapshots"), time.Now(), every)
				if err != nil && ctx.Err() == nil {
					logger.Error("control snapshot not declared", "error", err)
				} else if name != "" {
					logger.Info("control snapshot declared", "project", store.ControlProject, "task", name)
				}
				name, err = st.ControlSourcesTask(dbtx.WithHolder(ctx, "control snapshots"), time.Now(), every)
				if err != nil && ctx.Err() == nil {
					logger.Error("control snapshot of the code not declared", "error", err)
				} else if name != "" {
					logger.Info("control snapshot of the code declared", "project", store.ControlProject, "task", name)
				}
				if time.Since(thinned) >= time.Hour {
					thinned = time.Now()
					dropped, err := st.ThinControlSnapshots(dbtx.WithHolder(ctx, "control snapshots"), time.Now())
					if err != nil && ctx.Err() == nil {
						logger.Error("control snapshots not thinned", "error", err)
					}
					n := 0
					for _, o := range dropped {
						if o.Dropped {
							n++
						}
					}
					if n > 0 {
						logger.Info("control snapshots thinned", "dropped", n)
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	if !daemonConfig.ObserveOnly {
		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				if err := st.ReconcileNodeQuarantines(dbtx.WithHolder(ctx, "node quarantines")); err != nil && ctx.Err() == nil {
					logger.Error("node quarantine reconciliation failed", "error", err)
				}
				if n, err := st.ReconcileOwnerUse(dbtx.WithHolder(ctx, "owner use")); err != nil && ctx.Err() == nil {
					logger.Error("owner use reconciliation failed", "error", err)
				} else if n > 0 {
					logger.Info("work suspended for its owner's use of a resource", "suspends", n)
				}
				if n, err := st.ReconcileMemoryPressure(dbtx.WithHolder(ctx, "memory pressure")); err != nil && ctx.Err() == nil {
					logger.Error("memory pressure reconciliation failed", "error", err)
				} else if n > 0 {
					logger.Info("work suspended for its node's memory pressure", "suspends", n)
				}
				if err := st.ReconcileGangs(dbtx.WithHolder(ctx, "gangs")); err != nil && ctx.Err() == nil {
					logger.Error("gang reconciliation failed", "error", err)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	if !daemonConfig.ObserveOnly {
		go func() {
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				if n, err := st.ReconcileSafeStaleLeases(dbtx.WithHolder(ctx, "stale leases")); err != nil && ctx.Err() == nil {
					logger.Error("stale lease reconciliation failed", "error", err)
				} else if n > 0 {
					logger.Info("stale leases released without confirmation", "count", n)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	if !daemonConfig.ObserveOnly {
		go (&hwpolicy.Policy{Store: st, Logger: logger}).Run(ctx)
	}
	go func() {
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			for _, h := range st.WriterLockHolding(30 * time.Second) {
				logger.Warn("writer lock still held", "holder", h.Holder, "seconds", h.Total.Seconds())
			}
			holds, window := st.WriterLockHolds()
			var total time.Duration
			for _, h := range holds {
				total += h.Total
			}
			if window <= 0 || total <= 0 {
				continue
			}
			logger.Info("writer lock held", "share", total.Seconds()/window.Seconds(), "window_seconds", window.Seconds())
			for i, h := range holds {
				if i >= 5 && float64(h.Count) < window.Seconds() {
					continue
				}
				logger.Info("writer lock held by", "holder", h.Holder, "count", h.Count, "seconds", h.Total.Seconds(), "max_seconds", h.Max.Seconds(), "share", h.Total.Seconds()/window.Seconds())
			}
		}
	}()
	if !daemonConfig.ObserveOnly {
		go runRoomLoop(dbtx.WithHolder(ctx, "room loop"), st, logger)
	}
	if !daemonConfig.ObserveOnly {
		go func() {
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				pruned, freed, err := apiServer.PruneSources(dbtx.WithHolder(ctx, "source prune"), time.Now().Add(-store.SourceRetention))
				if len(pruned) > 0 {
					logger.Info("code snapshots used by no live task removed", "snapshots", len(pruned), "pack_bytes", freed, "older_than", store.SourceRetention.String())
				}
				if err != nil && ctx.Err() == nil {
					logger.Error("code snapshot pruning failed", "error", err)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	if !daemonConfig.ObserveOnly {
		go func() {
			ticker := time.NewTicker(250 * time.Millisecond)
			defer ticker.Stop()
			for {
				if err := st.ReconcileProjectTasks(dbtx.WithHolder(ctx, "project tasks")); err != nil && ctx.Err() == nil {
					logger.Error("project orchestration reconciliation failed", "error", err)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	select {
	case <-ctx.Done():
		return stopServing(server, 5*time.Second, logger)
	case err := <-errCh:
		return err
	}
}

func stopServing(server *http.Server, grace time.Duration, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	err := server.Shutdown(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		logger.Warn("requests still open when the daemon stopped were cut off", "after_seconds", grace.Seconds())
		return server.Close()
	}
	return err
}

func fabricNetworks(declared []config.FabricNetwork) []store.FabricNetwork {
	out := make([]store.FabricNetwork, 0, len(declared))
	for _, n := range declared {
		out = append(out, store.FabricNetwork{Name: n.Name, VNI: n.VNI, Prefix: n.Prefix, MTU: n.MTU, HostsOnly: n.HostsOnly})
	}
	return out
}

func daemonRouting(c config.Config) string {
	if c.Fabric.Join && c.Fabric.Routing && c.Fabric.Prefix != "" {
		return c.Node.ID
	}
	return ""
}

type servedNames struct {
	ips atomic.Pointer[[]net.IP]
}

func (n *servedNames) set(cert tls.Certificate) {
	if len(cert.Certificate) == 0 {
		return
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return
	}
	ips := slices.Clone(leaf.IPAddresses)
	n.ips.Store(&ips)
}

func (n *servedNames) covers(address string) bool {
	ip := net.ParseIP(address)
	ips := n.ips.Load()
	return ip != nil && ips != nil && slices.ContainsFunc(*ips, ip.Equal)
}
