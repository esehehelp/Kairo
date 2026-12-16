package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"kairo/internal/agentclient"
	"kairo/internal/config"
	"kairo/internal/machine"
	"kairo/internal/store"
	"kairo/internal/tlsutil"
)

const (
	declarationReadEvery = 15 * time.Second
	declarationSettled   = 10 * time.Second
	declarationSendEvery = 10 * time.Minute
	declarationAbsent    = "missing"
)

type declarer interface {
	Declare(ctx context.Context, nodeID string, d *machine.Declaration, hash, readError string, dryRun bool) (store.DeclareResult, error)
	Withdraw(ctx context.Context, nodeID string) (store.DeclareResult, error)
}

func declarationPath(agentConfig string) string {
	return filepath.Join(filepath.Dir(agentConfig), machine.DeclarationFile)
}

func readDeclaration(path, nodeID string) (hash string, d *machine.Declaration, readError string, present bool) {
	body, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil, "", false
	}
	if err != nil {
		return machine.DeclarationHash([]byte("unreadable: " + err.Error())), nil, err.Error(), true
	}
	hash = machine.DeclarationHash(body)
	parsed, err := machine.ParseDeclaration(string(body), nodeID)
	if err != nil {
		return hash, nil, err.Error(), true
	}
	return hash, &parsed, "", true
}

type hostDeclaration struct {
	client declarer
	nodeID string
	path   string
	logger *slog.Logger
	sent   string
	sentAt time.Time
	seen   string
	seenAt time.Time
	said   string
	failed string
}

func (h *hostDeclaration) once(ctx context.Context, now time.Time) {
	hash, d, readError, present := readDeclaration(h.path, h.nodeID)
	if !present {
		hash = declarationAbsent
	}
	if hash != h.seen {
		h.seen, h.seenAt = hash, now
	}
	if hash == h.sent && now.Sub(h.sentAt) < declarationSendEvery || hash != h.sent && now.Sub(h.seenAt) < declarationSettled {
		return
	}
	previous := h.sent
	var result store.DeclareResult
	var err error
	if present {
		result, err = h.client.Declare(ctx, h.nodeID, d, hash, readError, false)
	} else {
		result, err = h.client.Withdraw(ctx, h.nodeID)
	}
	if err != nil {
		if ctx.Err() == nil && err.Error() != h.failed {
			h.logger.Warn("host declaration not sent; sent again every few seconds", "file", h.path, "error", err)
		}
		h.failed, h.sent = err.Error(), ""
		return
	}
	h.failed = ""
	said := result.ReadError + "\x00" + result.Problem
	changes := len(result.Changes) + len(result.HostChanges) + len(result.StoreChanges)
	switch {
	case result.Withdrawn:
		h.logger.Info("host declaration withdrawn: its file is gone and it was never applied, so the node stays declared by machine apply", "file", h.path)
	case result.ReadError != "" && said != h.said:
		h.logger.Warn("host declaration not read: the daemon keeps what this node declared before", "file", h.path, "error", result.ReadError)
	case result.Problem != "" && said != h.said:
		h.logger.Warn("host declaration not applied yet: the daemon applies it once nothing stands in its way", "file", h.path, "problem", result.Problem)
	case present && result.Applied && (changes > 0 || said != h.said || hash != previous):
		h.logger.Info("host declaration applied", "file", h.path, "gpus", len(result.Changes), "host", len(result.HostChanges), "stores", len(result.StoreChanges))
	}
	h.sent, h.sentAt, h.said = hash, now, said
}

func (h *hostDeclaration) run(ctx context.Context) {
	tick := time.NewTicker(declarationReadEvery)
	defer tick.Stop()
	for {
		h.once(ctx, time.Now())
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func machineCheck(args []string) error {
	fs := newFlags("machine check")
	agentConfig := fs.String("agent-config", "", "this host's agent TOML configuration; the host's declaration is "+machine.DeclarationFile+" beside it")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if *agentConfig == "" || len(positional) != 0 {
		return usageError("machine check requires --agent-config AGENT.toml and no arguments")
	}
	cfg, err := config.LoadAgent(*agentConfig)
	if err != nil {
		return fmt.Errorf("load agent config: %w", err)
	}
	path := declarationPath(*agentConfig)
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	d, err := machine.ParseDeclaration(string(body), cfg.Node.ID)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	var caPEM []byte
	if cfg.CAFile != "" {
		if caPEM, err = os.ReadFile(cfg.CAFile); err != nil {
			return fmt.Errorf("read ca_file: %w", err)
		}
	}
	tlsConfig, err := tlsutil.ClientConfig(caPEM)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	result, err := agentclient.New(cfg.ServerURL, cfg.Token, tlsConfig).Declare(ctx, cfg.Node.ID, &d, machine.DeclarationHash(body), "", true)
	if err != nil && cfg.Fabric.BootstrapURL != "" && ctx.Err() == nil {
		var bootstrapErr error
		if result, bootstrapErr = agentclient.New(cfg.Fabric.BootstrapURL, cfg.Token, tlsConfig).Declare(ctx, cfg.Node.ID, &d, machine.DeclarationHash(body), "", true); bootstrapErr == nil {
			err = nil
		} else {
			err = fmt.Errorf("%w (and at the fabric's bootstrap address: %v)", err, bootstrapErr)
		}
	}
	if err != nil {
		return err
	}
	if *asJSON {
		if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
			return err
		}
	} else {
		fmt.Print(formatCheck(path, cfg.Node.ID, result))
	}
	if result.Problem != "" || result.ReadError != "" || !result.Applied {
		return fmt.Errorf("node %s's declaration would not be applied as it stands", cfg.Node.ID)
	}
	return nil
}

func formatCheck(path, nodeID string, result store.DeclareResult) string {
	if result.Problem != "" {
		return fmt.Sprintf("%s: node %s's declaration would not be applied yet: %s\n", path, nodeID, result.Problem)
	}
	return fmt.Sprintf("%s: node %s\n", path, nodeID) + formatApply("would apply", result.MachineApplyResult)
}

func machineExport(args []string) error {
	fs := newFlags("machine export")
	api := apiFlag(fs)
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("machine export requires a NODE")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	var part machine.Declaration
	if err = client.callJSON(http.MethodGet, "/api/machines/nodes/"+url.PathEscape(positional[0])+"/declaration", nil, &part); err != nil {
		return err
	}
	fmt.Print(machine.FormatDeclaration(part))
	return nil
}

func formatDeclarations(declarations []store.NodeDeclaration) string {
	if len(declarations) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintln(&b, "\nnodes that declare themselves ("+machine.DeclarationFile+" beside their agent's configuration; until one is first applied, the node is still declared by machine apply):")
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NODE\tSTATE\tAPPLIED\tRECEIVED")
	for _, d := range declarations {
		state := "applied"
		switch {
		case d.Declaration == nil:
			state = "never read"
		case d.AppliedHash == "":
			state = "never applied"
		case d.Problem != "":
			state = "pending"
		case d.AppliedHash != d.DeclarationHash:
			state = "not yet applied"
		}
		if d.ReadError != "" {
			state += ", file not read"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", d.NodeID, state, dash(d.AppliedAt), d.ReceivedAt)
	}
	w.Flush()
	for _, d := range declarations {
		if d.ReadError != "" {
			fmt.Fprintf(&b, "  %s: its %s is not read (the last one read stays): %s\n", d.NodeID, machine.DeclarationFile, d.ReadError)
		}
		if d.Problem != "" {
			fmt.Fprintf(&b, "  %s: not applied yet (tried again every minute): %s\n", d.NodeID, d.Problem)
		}
	}
	return b.String()
}

func machineForget(args []string) error {
	fs := newFlags("machine forget")
	api := apiFlag(fs)
	var gpus, stores stringList
	fs.Var(&gpus, "gpu", "a GPU (UUID) the node declares (repeatable)")
	fs.Var(&stores, "store", "a store the node declares (repeatable)")
	all := fs.Bool("all", false, "everything the node declares: its GPUs, its stores and its host")
	confirm := fs.Bool("confirm", false, "forget it: without it, nothing changes")
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("machine forget requires a NODE")
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/machines/forgets", store.MachineForgetRequest{Node: positional[0], GPUs: gpus, Stores: stores, All: *all, Confirm: *confirm})
	if routeMissing(err) {
		return fmt.Errorf("the daemon does not forget a node's declaration: %s", olderDaemonHint())
	}
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var result store.MachineForgetResult
	if err := json.Unmarshal(payload, &result); err != nil {
		return fmt.Errorf("decode forget: %w", err)
	}
	fmt.Print(formatMachineForget(result))
	return nil
}

func formatMachineForget(r store.MachineForgetResult) string {
	var b strings.Builder
	for _, c := range r.Changes {
		fmt.Fprintf(&b, "GPU %s: node %s -> %s\n", c.UUID, dash(c.From), dash(c.To))
	}
	for _, c := range r.StoreChanges {
		if c.To == nil {
			fmt.Fprintf(&b, "store %s: no longer declared\n", c.Store)
		}
	}
	for _, c := range r.HostChanges {
		if c.To == nil {
			fmt.Fprintf(&b, "host %s: no longer declared\n", c.Host)
		}
	}
	for _, id := range r.DataLeft {
		fmt.Fprintf(&b, "store %s still has data recorded on it: settle it next with kairo data forget --store %s (a dry run first)\n", id, id)
	}
	what := fmt.Sprintf("%d GPU(s) and %d store(s)", len(r.GPUs), len(r.Stores))
	switch {
	case r.Forgotten && r.Central:
		fmt.Fprintf(&b, "node %s: %s forgotten; it no longer declares itself (its agent, if it comes back, declares it afresh)\n", r.Node, what)
	case r.Forgotten:
		fmt.Fprintf(&b, "node %s: %s forgotten\n", r.Node, what)
	default:
		fmt.Fprintf(&b, "node %s: %s to forget; nothing changed: run again with --confirm\n", r.Node, what)
	}
	return b.String()
}
