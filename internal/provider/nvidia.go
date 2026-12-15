package provider

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"kairo/internal/orchestration"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kairo/internal/extcmd"
	"kairo/internal/processidentity"
	"kairo/internal/store"
)

const nvidiaSMITimeout = 20 * time.Second

type NVIDIA struct {
	ProviderID            string
	NodeID                string
	TTL                   time.Duration
	Timeout               time.Duration
	Command               func(context.Context, ...string) ([]byte, error)
	ProcessIdentity       func(int) (string, error)
	ProcessLineage        func(int, string) processidentity.Lineage
	GraphicsExplainVRAM   *bool
	GraphicsVRAMAllowance int64
	Owner                 *OwnerUse
	KairoVRAM             func() (map[string]int64, error)

	query atomic.Int32
	vm    wslcVRAM
	owned gpuOwnerReadings
	seen  seenGPUs
	drew  map[int]time.Time
	drawn sync.Mutex
}

const seenGPUsFresh = 5 * time.Second

type seenGPUs struct {
	mu    sync.Mutex
	at    time.Time
	uuids map[string]bool
}

func (s *seenGPUs) note(gpus []map[string]string) {
	uuids := map[string]bool{}
	for _, gpu := range gpus {
		uuids[gpu["uuid"]] = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.at, s.uuids = time.Now(), uuids
}

func (s *seenGPUs) freshly(uuid string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return time.Since(s.at) < seenGPUsFresh && s.uuids[uuid]
}

func (p *NVIDIA) ID() string { return p.ProviderID }

func (p *NVIDIA) run(ctx context.Context, args ...string) ([]byte, error) {
	timeout := p.Timeout
	if timeout == 0 {
		timeout = nvidiaSMITimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var body []byte
	var err error
	if p.Command != nil {
		body, err = p.Command(ctx, args...)
	} else {
		body, err = extcmd.Output(ctx, "nvidia-smi", args...)
	}
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, fmt.Errorf("did not finish within %s: %w", timeout, ctx.Err())
	}
	return body, err
}

var nvidiaInventoryFields = []string{"uuid", "index", "memory.total", "memory.free", "utilization.gpu", "temperature.gpu"}

var nvidiaQueries = [][]string{
	append(slices.Clone(nvidiaInventoryFields), "compute_cap", "power.draw.average", "power.draw", "enforced.power.limit", "power.default_limit", "power.min_limit", "power.max_limit",
		"clocks.sm", "clocks.mem", "clocks.max.sm", "clocks.max.mem", "pstate", "clocks_event_reasons.active",
		"pcie.link.gen.gpucurrent", "pcie.link.gen.max", "pcie.link.width.current", "pcie.link.width.max", "utilization.memory", "fan.speed", "pci.bus_id"),
	append(slices.Clone(nvidiaInventoryFields), "power.draw.average", "power.draw", "enforced.power.limit", "power.default_limit", "power.min_limit", "power.max_limit",
		"clocks.sm", "clocks.mem", "clocks.max.sm", "clocks.max.mem", "pstate", "clocks_event_reasons.active",
		"pcie.link.gen.gpucurrent", "pcie.link.gen.max", "pcie.link.width.current", "pcie.link.width.max", "utilization.memory", "fan.speed", "pci.bus_id"),
	append(slices.Clone(nvidiaInventoryFields), "power.draw", "enforced.power.limit", "power.default_limit", "power.min_limit", "power.max_limit",
		"clocks.sm", "clocks.mem", "clocks.max.sm", "clocks.max.mem", "pstate", "clocks_throttle_reasons.active",
		"pcie.link.gen.current", "pcie.link.gen.max", "pcie.link.width.current", "pcie.link.width.max", "utilization.memory", "fan.speed", "pci.bus_id"),
	nvidiaInventoryFields,
}

func rejectedQuery(err error) bool {
	var exit interface{ ExitCode() int }
	return errors.As(err, &exit) && exit.ExitCode() == 2
}

func (p *NVIDIA) queryGPUs(ctx context.Context) ([]map[string]string, error) {
	for i := int(p.query.Load()); ; i++ {
		fields := nvidiaQueries[i]
		body, err := p.run(ctx, "--query-gpu="+strings.Join(fields, ","), "--format=csv,noheader,nounits")
		if err != nil {
			if i+1 < len(nvidiaQueries) && rejectedQuery(err) {
				continue
			}
			return nil, fmt.Errorf("nvidia-smi inventory: %w", err)
		}
		p.query.Store(int32(i))
		records, err := csv.NewReader(strings.NewReader(string(body))).ReadAll()
		if err != nil {
			return nil, err
		}
		gpus := make([]map[string]string, 0, len(records))
		for _, row := range records {
			if len(row) != len(fields) {
				return nil, errors.New("unexpected nvidia-smi GPU row")
			}
			gpu := make(map[string]string, len(fields))
			for j, field := range fields {
				gpu[field] = strings.TrimSpace(row[j])
			}
			gpus = append(gpus, gpu)
		}
		return gpus, nil
	}
}

func nvidiaValue(gpu map[string]string, field string) (string, bool) {
	v := gpu[field]
	if v == "" || strings.HasPrefix(v, "[") || strings.EqualFold(v, "N/A") {
		return "", false
	}
	return v, true
}

func nvidiaFloat(gpu map[string]string, fields ...string) *float64 {
	for _, field := range fields {
		if v, ok := nvidiaValue(gpu, field); ok {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				return &f
			}
		}
	}
	return nil
}

func nvidiaInt(gpu map[string]string, fields ...string) *int64 {
	for _, field := range fields {
		if v, ok := nvidiaValue(gpu, field); ok {
			if n, err := strconv.ParseUint(v, 0, 64); err == nil {
				i := int64(n)
				return &i
			}
		}
	}
	return nil
}

func pciAddress(bus, device, function uint64) string {
	return fmt.Sprintf("%02x:%02x.%x", bus, device, function)
}

func nvidiaPCIAddress(gpu map[string]string) (string, bool) {
	v, ok := nvidiaValue(gpu, "pci.bus_id")
	if !ok {
		return "", false
	}
	parts := strings.Split(v, ":")
	if len(parts) < 2 {
		return "", false
	}
	device, function, ok := strings.Cut(parts[len(parts)-1], ".")
	if !ok {
		return "", false
	}
	b, err1 := strconv.ParseUint(parts[len(parts)-2], 16, 8)
	d, err2 := strconv.ParseUint(device, 16, 8)
	f, err3 := strconv.ParseUint(function, 16, 8)
	if err1 != nil || err2 != nil || err3 != nil {
		return "", false
	}
	return pciAddress(b, d, f), true
}

func deviceSample(gpu map[string]string) *store.DeviceSample {
	if _, queried := gpu["power.draw"]; !queried {
		return nil
	}
	s := &store.DeviceSample{
		PowerW:         nvidiaFloat(gpu, "power.draw.average", "power.draw"),
		PowerLimitW:    nvidiaFloat(gpu, "enforced.power.limit"),
		SMClockMHz:     nvidiaInt(gpu, "clocks.sm"),
		MemClockMHz:    nvidiaInt(gpu, "clocks.mem"),
		EventReasons:   nvidiaInt(gpu, "clocks_event_reasons.active", "clocks_throttle_reasons.active"),
		MemUtilization: nvidiaFloat(gpu, "utilization.memory"),
		FanPercent:     nvidiaFloat(gpu, "fan.speed"),
		PCIeGen:        nvidiaInt(gpu, "pcie.link.gen.gpucurrent", "pcie.link.gen.current"),
		PCIeWidth:      nvidiaInt(gpu, "pcie.link.width.current"),
		DeviceProperties: store.DeviceProperties{
			DefaultPowerLimitW: nvidiaFloat(gpu, "power.default_limit"),
			MinPowerLimitW:     nvidiaFloat(gpu, "power.min_limit"),
			MaxPowerLimitW:     nvidiaFloat(gpu, "power.max_limit"),
			MaxSMClockMHz:      nvidiaInt(gpu, "clocks.max.sm"),
			MaxMemClockMHz:     nvidiaInt(gpu, "clocks.max.mem"),
			PCIeGenMax:         nvidiaInt(gpu, "pcie.link.gen.max"),
			PCIeWidthMax:       nvidiaInt(gpu, "pcie.link.width.max"),
		},
	}
	if v, ok := nvidiaValue(gpu, "pstate"); ok {
		s.PState = &v
	}
	return s
}

func (p *NVIDIA) Observe(ctx context.Context) (Snapshot, error) {
	gpus, err := p.queryGPUs(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	p.seen.note(gpus)
	t := time.Now().UTC()
	ttl := p.TTL
	if ttl == 0 {
		ttl = 15 * time.Second
	}
	snap := Snapshot{}
	byIndex := map[string]struct{ uuid, resource string }{}
	used := map[string]int64{}
	kairo := map[string]int64{}
	readKairo := p.KairoVRAM
	if readKairo == nil {
		readKairo = p.vm.read
	}
	kairoByAddress, _ := readKairo()
	processes, processErr := p.run(ctx, "pmon", "-c", "1", "-s", "um")
	for _, gpu := range gpus {
		uuid, index := gpu["uuid"], gpu["index"]
		total, err := strconv.ParseInt(gpu["memory.total"], 10, 64)
		if err != nil {
			return Snapshot{}, err
		}
		free, err := strconv.ParseInt(gpu["memory.free"], 10, 64)
		if err != nil {
			return Snapshot{}, err
		}
		total *= 1024 * 1024
		free *= 1024 * 1024
		resourceID := "gpu-" + strings.ToLower(strings.ReplaceAll(uuid, "GPU-", ""))
		byIndex[index] = struct{ uuid, resource string }{uuid, resourceID}
		used[uuid] = total - free
		if address, ok := nvidiaPCIAddress(gpu); ok && kairoByAddress[address] > 0 {
			kairo[uuid] = kairoByAddress[address]
		}
		binding, _ := json.Marshal(map[string]string{"cuda_index": index, "uuid": uuid})
		attributes := map[string]any{"uuid": uuid}
		if cc := strings.TrimSpace(gpu["compute_cap"]); orchestration.ValidComputeCapability(cc) {
			attributes["compute_capability"] = cc
		}
		attrs, _ := json.Marshal(attributes)
		snap.Resources = append(snap.Resources, store.ResourceInstance{ID: resourceID, NodeID: p.NodeID, ProviderID: p.ProviderID, Kind: "gpu", StableIdentity: uuid, Binding: binding, Attributes: attrs, AdminState: "enabled"})
		stamp, valid := t.Format(time.RFC3339Nano), t.Add(ttl).Format(time.RFC3339Nano)
		facts := map[string]any{"source": "nvidia-smi"}
		if kairo[uuid] > 0 {
			facts["kairo_vm_bytes"] = kairo[uuid]
		}
		if processErr != nil {
			facts["processes"], facts["processes_error"] = store.ProcessesNotRead, "nvidia-smi pmon: "+processErr.Error()
		}
		evidence, _ := json.Marshal(facts)
		snap.Observations = append(snap.Observations, store.Observation{ResourceID: resourceID, ObservedAt: stamp, ValidUntil: valid, TotalBytes: &total, FreeBytes: &free,
			Utilization: nvidiaFloat(gpu, "utilization.gpu"), TemperatureC: nvidiaFloat(gpu, "temperature.gpu"), Evidence: evidence, Device: deviceSample(gpu)})
	}
	if processErr != nil {
		return snap, nil
	}
	seenProcess := map[string]bool{}
	graphics := map[string]bool{}
	owner := map[string][]ownerProcess{}
	drawing := map[string][]ownerProcess{}
	{
		cols := pmonColumns{gpu: 0, pid: 1, kind: 2, sm: -1, fb: 3, command: 4}
		header := false
		for _, line := range strings.Split(string(processes), "\n") {
			if trimmed := strings.TrimSpace(line); strings.HasPrefix(trimmed, "#") {
				if !header {
					cols, header = parsePmonHeader(trimmed, cols), true
				}
				continue
			}
			fields := strings.Fields(line)
			if len(fields) < 4 || len(fields) <= cols.fb || len(fields) <= cols.kind {
				continue
			}
			entry, ok := byIndex[fields[cols.gpu]]
			pid, parseErr := strconv.Atoi(fields[cols.pid])
			processType := fields[cols.kind]
			name := fields[len(fields)-1]
			if cols.command < len(fields) {
				name = strings.Join(fields[cols.command:], " ")
			}
			fb, _ := strconv.Atoi(fields[cols.fb])
			if ok && parseErr == nil && pid > 0 && strings.Contains(processType, "G") {
				graphics[entry.uuid] = true
				drew, _ := strconv.ParseFloat(fieldAt(fields, cols.sm), 64)
				drawing[entry.uuid] = append(drawing[entry.uuid], ownerProcess{PID: pid, Name: name, SM: drew})
				if sm, err := strconv.ParseFloat(fieldAt(fields, cols.sm), 64); err == nil && sm > 0 && !strings.HasPrefix(strings.ToLower(name), "vmmem") {
					owner[entry.uuid] = append(owner[entry.uuid], ownerProcess{PID: pid, Name: name, SM: sm})
				}
			}
			if !ok || parseErr != nil || pid <= 0 || !isComputeProcess(processType, name, fb) {
				continue
			}
			uuid, resourceID := entry.uuid, entry.resource
			if resourceID == "" {
				continue
			}
			seenProcess[uuid] = true
			pidText := strconv.Itoa(pid)
			identityFn := p.ProcessIdentity
			if identityFn == nil {
				identityFn = processidentity.ForPID
			}
			identity, identityErr := identityFn(pid)
			var lineage processidentity.Lineage
			if identityErr != nil {
				identity = "pid:" + pidText + ":start:unknown"
			} else {
				lineageFn := p.ProcessLineage
				if lineageFn == nil {
					lineageFn = processidentity.LineageOf
				}
				lineage = lineageFn(pid, identity)
			}
			detail := map[string]string{"pid": pidText, "process_name": name, "gpu_uuid": uuid, "process_type": processType}
			if lineage.AttemptID != "" {
				detail["attempt_id"] = lineage.AttemptID
			}
			evidence, _ := json.Marshal(detail)
			identityHash := fmt.Sprintf("%x", sha256.Sum256([]byte(identity)))[:16]
			snap.Claims = append(snap.Claims, store.ExternalClaim{ID: "claim-" + resourceID + "-process-" + identityHash, ResourceID: resourceID, ClaimKind: "external_process", ProcessIdentity: &identity, Evidence: evidence, AttemptID: lineage.AttemptID, Ancestors: lineage.Ancestors})
		}
	}
	for uuid, bytes := range used {
		explains := func(b int64) bool {
			return b <= 1024*1024*1024 || graphics[uuid] && p.graphicsExplainVRAM() && b <= p.graphicsVRAMAllowance()
		}
		if !seenProcess[uuid] && !explains(bytes) {
			resourceID := ""
			for _, entry := range byIndex {
				if entry.uuid == uuid {
					resourceID = entry.resource
					break
				}
			}
			detail := map[string]any{"used_memory_bytes": bytes, "gpu_uuid": uuid, "reason": "significant_vram_without_attributed_process"}
			if kairo[uuid] > 0 {
				detail["kairo_vm_bytes"] = kairo[uuid]
				detail["kairo_vm_explains"] = explains(bytes - min(bytes, kairo[uuid]))
			}
			evidence, _ := json.Marshal(detail)
			snap.Claims = append(snap.Claims, store.ExternalClaim{ID: "claim-" + resourceID + "-unattributed", ResourceID: resourceID, ClaimKind: "unattributed_activity", Evidence: evidence})
		}
	}
	gaming := map[string]bool{}
	if p.Owner.watchesGames() {
		now := p.Owner.now()
		present, _ := p.Owner.present()
		p.drawn.Lock()
		defer p.drawn.Unlock()
		if p.drew == nil {
			p.drew = map[int]time.Time{}
		}
		live := map[int]bool{}
		for _, entry := range byIndex {
			var games []map[string]any
			for _, d := range drawing[entry.uuid] {
				live[d.PID] = true
				path, ok := p.Owner.game(d.PID)
				if !ok {
					continue
				}
				if d.SM > 0 {
					p.drew[d.PID] = now
				}
				last, drew := p.drew[d.PID]
				if drawn := drew && now.Sub(last) < gameActive; drawn || present {
					games = append(games, map[string]any{"pid": d.PID, "name": d.Name, "path": path, "sm_percent": d.SM, "drawing": drawn})
				}
			}
			if len(games) > 0 && entry.resource != "" {
				gaming[entry.uuid] = true
				snap.Claims = append(snap.Claims, ownerClaim(entry.resource, map[string]any{"source": "game", "gpu_uuid": entry.uuid, "games": games, "owner_present": present}))
			}
		}
		for pid := range p.drew {
			if !live[pid] {
				delete(p.drew, pid)
			}
		}
	}
	if p.Owner.observed() {
		present, _ := p.Owner.present()
		threshold := p.Owner.gpuThreshold(present)
		now := p.Owner.now()
		for _, entry := range byIndex {
			sum, top, ok := p.owned.add(entry.uuid, now, owner[entry.uuid])
			if ok && sum >= threshold && !gaming[entry.uuid] {
				snap.Claims = append(snap.Claims, ownerClaim(entry.resource, map[string]any{"source": "observed", "gpu_uuid": entry.uuid, "sm_percent": sum,
					"threshold_percent": threshold, "owner_present": present, "window_seconds": ownerWindow.Seconds(), "processes": top}))
			}
		}
	}
	return snap, nil
}

type pmonColumns struct{ gpu, pid, kind, sm, fb, command int }

func parsePmonHeader(line string, def pmonColumns) pmonColumns {
	c := def
	for i, name := range strings.Fields(strings.TrimPrefix(line, "#")) {
		switch name {
		case "gpu":
			c.gpu = i
		case "pid":
			c.pid = i
		case "type":
			c.kind = i
		case "sm":
			c.sm = i
		case "fb":
			c.fb = i
		case "command":
			c.command = i
		}
	}
	return c
}

func fieldAt(fields []string, i int) string {
	if i < 0 || i >= len(fields) {
		return ""
	}
	return fields[i]
}

const defaultGraphicsVRAMAllowance = int64(3) << 30

func (p *NVIDIA) graphicsVRAMAllowance() int64 {
	if p.GraphicsVRAMAllowance > 0 {
		return p.GraphicsVRAMAllowance
	}
	return defaultGraphicsVRAMAllowance
}

func (p *NVIDIA) graphicsExplainVRAM() bool {
	if p.GraphicsExplainVRAM != nil {
		return *p.GraphicsExplainVRAM
	}
	return runtime.GOOS == "windows"
}

func isComputeProcess(processType, name string, framebufferMiB int) bool {
	if processType == "C" {
		return true
	}
	if !strings.Contains(processType, "C") {
		return false
	}
	if framebufferMiB > 64 {
		return true
	}
	lower := strings.ToLower(name)
	for _, marker := range []string{"python", "torchrun", "llama", "vllm", "cuda"} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}
func (p *NVIDIA) Prepare(ctx context.Context, r store.ResourceInstance) error {
	if r.NodeID != p.NodeID || r.ProviderID != p.ProviderID || r.Kind != "gpu" {
		return errors.New("GPU disappeared during prepare")
	}
	if p.seen.freshly(r.StableIdentity) {
		return nil
	}
	gpus, err := p.queryGPUs(ctx)
	if err != nil {
		return err
	}
	p.seen.note(gpus)
	if p.seen.freshly(r.StableIdentity) {
		return nil
	}
	return errors.New("GPU disappeared during prepare")
}
func (p *NVIDIA) Release(context.Context, store.ResourceInstance) error { return nil }
