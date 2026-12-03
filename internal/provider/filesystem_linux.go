//go:build linux

package provider

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"kairo/internal/config"
	"kairo/internal/store"
	"kairo/internal/thinpool"
)

// Filesystem reports capacity of the configured mount points (for example
// "/" or "/srv") on a Linux node.
type Filesystem struct {
	ProviderID  string
	NodeID      string
	Filesystems []string
	ThinPools   []string
	TTL         time.Duration
}

func (p *Filesystem) ID() string { return p.ProviderID }

func (p *Filesystem) Observe(context.Context) (Snapshot, error) {
	snap := Snapshot{}
	t := time.Now().UTC()
	ttl := p.TTL
	if ttl == 0 {
		ttl = 15 * time.Second
	}
	// each one a mount point now, and only those: a disk unmounted leaves
	// its mount point a directory of the filesystem above it, whose figures
	// it would report as its own (pve0's LV read as its / for a moment,
	// 2026-11-29); one gone is not observed (its figures go stale), the rest
	// are
	mounts, mountsErr := mountPoints()
	var failed error
	for _, filesystem := range p.Filesystems {
		resourceID := p.NodeID + "-disk-" + filesystem
		binding, _ := json.Marshal(map[string]string{"filesystem": filesystem})
		snap.Resources = append(snap.Resources, store.ResourceInstance{ID: resourceID, NodeID: p.NodeID, ProviderID: p.ProviderID, Kind: "disk", StableIdentity: filesystem, Binding: binding, Attributes: json.RawMessage(`{}`), AdminState: "enabled"})
		if mountsErr == nil && !mounts[filepath.Clean(filesystem)] {
			continue
		}
		var st syscall.Statfs_t
		if err := syscall.Statfs(filesystem, &st); err != nil {
			failed = err
			continue
		}
		totalI := int64(st.Blocks) * int64(st.Bsize)
		freeI := int64(st.Bavail) * int64(st.Bsize)
		// the disks it is on: their temperature (the hottest's), and their
		// health as evidence
		disks := diskHealth(filesystem)
		facts := map[string]any{}
		if len(disks) > 0 {
			facts["disks"] = disks
		}
		if pool := thinpool.Behind(filesystem); pool != "" {
			if usage, err := thinpool.Read(pool); err == nil {
				_, room := usage.Room()
				facts["thin_pool"] = pool
				if room < freeI {
					facts["free_on_filesystem_bytes"] = freeI
					freeI = room
				}
			}
		}
		evidence, _ := json.Marshal(facts)
		snap.Observations = append(snap.Observations, store.Observation{ResourceID: resourceID, ObservedAt: t.Format(time.RFC3339Nano), ValidUntil: t.Add(ttl).Format(time.RFC3339Nano), TotalBytes: &totalI, FreeBytes: &freeI, TemperatureC: hottest(disks), Evidence: evidence})
	}
	for _, pool := range p.ThinPools {
		identity := config.ThinPoolPrefix + pool
		resourceID := p.NodeID + "-disk-" + identity
		binding, _ := json.Marshal(map[string]string{"thin_pool": pool})
		snap.Resources = append(snap.Resources, store.ResourceInstance{ID: resourceID, NodeID: p.NodeID, ProviderID: p.ProviderID, Kind: "disk", StableIdentity: identity, Binding: binding, Attributes: json.RawMessage(`{}`), AdminState: "enabled"})
		usage, err := thinpool.Read(pool)
		if err != nil {
			failed = err
			continue
		}
		total, free := usage.Room()
		evidence, _ := json.Marshal(map[string]any{"thin_pool": pool, "size_bytes": usage.Size, "data_percent": usage.Data, "metadata_percent": usage.Metadata, "kept_free_bytes": usage.Size - total})
		snap.Observations = append(snap.Observations, store.Observation{ResourceID: resourceID, ObservedAt: t.Format(time.RFC3339Nano), ValidUntil: t.Add(ttl).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free, Evidence: evidence})
	}
	if len(snap.Observations) == 0 && failed != nil {
		return Snapshot{}, failed
	}
	return snap, nil
}

// mountPoints are the mount points of this mount namespace
// (/proc/self/mountinfo, its fifth field, octal escapes undone).
func mountPoints() (map[string]bool, error) {
	body, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, line := range strings.Split(string(body), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 4 {
			out[filepath.Clean(unescapeMount(fields[4]))] = true
		}
	}
	return out, nil
}

// unescapeMount undoes mountinfo's octal escapes (\040 for a space).
func unescapeMount(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(n))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func (p *Filesystem) Prepare(ctx context.Context, r store.ResourceInstance) error {
	_, err := p.Observe(ctx)
	return err
}

func (p *Filesystem) Release(context.Context, store.ResourceInstance) error { return nil }
