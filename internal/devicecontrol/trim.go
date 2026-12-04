package devicecontrol

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"kairo/internal/extcmd"
	"kairo/internal/store"
)

type TrimDaemon interface {
	TrimsToMake(ctx context.Context, nodeID string) ([]store.TrimOrder, error)
	RecordTrim(ctx context.Context, nodeID string, done store.TrimDone) error
}

const (
	trimPoll    = 5 * time.Minute
	trimTimeout = time.Hour
)

func PctFstrim(ctx context.Context, vmid int) (string, error) {
	out, err := extcmd.Output(ctx, "pct", "fstrim", strconv.Itoa(vmid))
	return strings.TrimSpace(string(out)), err
}

type trimState struct {
	mu      sync.Mutex
	at      time.Time
	running bool
}

func (c *Controller) trim(ctx context.Context) {
	daemon, ok := c.Daemon.(TrimDaemon)
	if !ok {
		return
	}
	c.trims.mu.Lock()
	due := !c.trims.running && c.now().Sub(c.trims.at) >= trimPoll
	if due {
		c.trims.running, c.trims.at = true, c.now()
	}
	c.trims.mu.Unlock()
	if !due {
		return
	}
	run := func() {
		defer func() {
			c.trims.mu.Lock()
			c.trims.running = false
			c.trims.mu.Unlock()
		}()
		c.trimDue(context.WithoutCancel(ctx), daemon)
	}
	if c.trimSync {
		run()
		return
	}
	go run()
}

func (c *Controller) trimDue(ctx context.Context, daemon TrimDaemon) {
	orders, err := daemon.TrimsToMake(ctx, c.Node.ID)
	if err != nil {
		c.logger().Debug("cannot ask for trims", "error", err)
		return
	}
	trimmer := c.Trimmer
	if trimmer == nil {
		trimmer = PctFstrim
	}
	for _, o := range orders {
		started := c.now()
		runCtx, cancel := context.WithTimeout(ctx, trimTimeout)
		out, err := trimmer(runCtx, o.VMID)
		cancel()
		done := store.TrimDone{NodeID: o.NodeID, Output: out}
		if err != nil {
			done.Problem = err.Error()
			c.logger().Warn("container not trimmed", "node_id", o.NodeID, "vmid", o.VMID, "error", err, "output", out)
		} else {
			c.logger().Info("container trimmed", "node_id", o.NodeID, "vmid", o.VMID, "deleted_bytes", o.RequestedBytes,
				"seconds", c.now().Sub(started).Seconds(), "output", out)
		}
		if err := daemon.RecordTrim(ctx, c.Node.ID, done); err != nil {
			c.logger().Warn("trim not recorded", "node_id", o.NodeID, "error", err)
		}
	}
}
