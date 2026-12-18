package machine

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

const CPU = "cpu"

const MaxSlowdownLimit = 0.5

type Spec struct {
	Nodes  []Node  `toml:"nodes" json:"nodes"`
	Hosts  []Host  `toml:"hosts" json:"hosts,omitempty"`
	Stores []Store `toml:"stores" json:"stores,omitempty"`
}

const (
	StoreDurable  = "durable"
	StoreVolatile = "volatile"
)

const StoreBackendLocalFS = "local-fs"

type Store struct {
	ID               string `toml:"id" json:"id"`
	Class            string `toml:"class" json:"class"`
	Node             string `toml:"node" json:"node"`
	Executor         string `toml:"executor" json:"executor,omitempty"`
	Root             string `toml:"root" json:"root"`
	Filesystem       string `toml:"filesystem" json:"filesystem"`
	Backend          string `toml:"backend" json:"backend"`
	ReserveFreeBytes int64  `toml:"reserve_free_bytes" json:"reserve_free_bytes,omitempty"`
	MovedFrom        string `toml:"moved_from" json:"moved_from,omitempty"`
	Drain            bool   `toml:"drain" json:"drain,omitempty"`
	Containers       bool   `toml:"containers" json:"containers,omitempty"`
	MoveWait         string `toml:"-" json:"move_wait,omitempty"`

	MoveIdentity string `toml:"-" json:"move_identity,omitempty"`
}

func (s Store) Normalized() Store {
	if s.Backend == "" {
		s.Backend = StoreBackendLocalFS
	}
	return s
}

func StoreRootIsAbsolute(root string) bool {
	if strings.HasPrefix(root, "/") {
		return true
	}
	return len(root) >= 3 && root[1] == ':' && (root[2] == '/' || root[2] == '\\') &&
		(root[0] >= 'a' && root[0] <= 'z' || root[0] >= 'A' && root[0] <= 'Z')
}

func (s Spec) validateStores() error {
	ids := map[string]bool{}
	roots := map[string][]Store{}
	engines := map[string]string{}
	for _, raw := range s.Stores {
		store := raw.Normalized()
		switch {
		case store.ID == "":
			return errors.New("every [[stores]] needs an id")
		case ids[store.ID]:
			return fmt.Errorf("store %s is declared twice", store.ID)
		}
		ids[store.ID] = true
		switch {
		case store.Class != StoreDurable && store.Class != StoreVolatile:
			return fmt.Errorf("store %s: class %q is neither %q nor %q", store.ID, store.Class, StoreDurable, StoreVolatile)
		case store.Backend != StoreBackendLocalFS:
			return fmt.Errorf("store %s: backend %q is not supported (only %q)", store.ID, store.Backend, StoreBackendLocalFS)
		case store.Node == "":
			return fmt.Errorf("store %s needs a node", store.ID)
		}
		if err := checkStoreRoot(store.Root); err != nil {
			return fmt.Errorf("store %s: %w", store.ID, err)
		}
		switch {
		case store.Filesystem == "":
			return fmt.Errorf("store %s needs a filesystem (the identity of the node's disk it is on)", store.ID)
		case store.ReserveFreeBytes < 0:
			return fmt.Errorf("store %s: reserve_free_bytes is negative", store.ID)
		case store.Drain && store.Class != StoreDurable:
			return fmt.Errorf("store %s: only a durable store is drained", store.ID)
		case store.Drain && store.MovedFrom != "":
			return fmt.Errorf("store %s: a store being moved is not drained", store.ID)
		}
		if store.Containers {
			if store.Class != StoreVolatile {
				return fmt.Errorf("store %s: only a volatile store holds a node's containers (their engine's disks can be made again)", store.ID)
			}
			if other, taken := engines[store.Node]; taken {
				return fmt.Errorf("stores %s and %s both hold node %s's containers (one store does)", other, store.ID, store.Node)
			}
			engines[store.Node] = store.ID
		}
		if store.MovedFrom != "" {
			if err := checkStoreRoot(store.MovedFrom); err != nil {
				return fmt.Errorf("store %s: moved_from: %w", store.ID, err)
			}
			if err := checkMove(store.MovedFrom, store.Root); err != nil {
				return fmt.Errorf("store %s: %w", store.ID, err)
			}
		}
		for _, other := range roots[store.Node] {
			if RootsOverlap(store.Root, other.Root) {
				return fmt.Errorf("stores %s and %s have nested roots %s and %s on node %s (one place, or one inside the other)", other.ID, store.ID, other.Root, store.Root, store.Node)
			}
		}
		roots[store.Node] = append(roots[store.Node], store)
	}
	return nil
}

func checkMove(from, root string) error {
	f, r := StoreRootKey(from), StoreRootKey(root)
	switch {
	case f == r:
		return nil
	case strings.HasPrefix(from, "/") != strings.HasPrefix(root, "/"):
		return fmt.Errorf("moved_from %s and root %s are not paths of one kind of node", from, root)
	case RootsOverlap(from, root):
		return fmt.Errorf("moved_from %s and root %s are one inside the other", from, root)
	}
	return nil
}

const (
	SystemVolumeAttribute       = "system_volume"
	UnownedFilesystemsAttribute = "unowned_filesystems"
)

func UnownedFilesystems(attributes map[string]string) map[string]bool {
	out := map[string]bool{}
	for _, fs := range strings.Split(attributes[UnownedFilesystemsAttribute], ",") {
		if fs = strings.ToUpper(strings.TrimSpace(fs)); fs != "" {
			out[fs] = true
		}
	}
	return out
}

func OnVolume(root, volume string) bool {
	return len(volume) == 2 && volume[1] == ':' && len(root) >= 2 && strings.EqualFold(root[:2], volume)
}

type Node struct {
	ID   string   `toml:"id" json:"id"`
	GPUs []string `toml:"gpus" json:"gpus"`
}

type Host struct {
	ID           string         `toml:"id" json:"id"`
	Nodes        []string       `toml:"nodes" json:"nodes"`
	Controller   string         `toml:"controller" json:"controller,omitempty"`
	MaxSlowdown  float64        `toml:"max_slowdown" json:"max_slowdown,omitempty"`
	FanSpeed     int            `toml:"fan_speed" json:"fan_speed,omitempty"`
	Devices      []Device       `toml:"devices" json:"devices,omitempty"`
	Containers   map[string]int `toml:"containers" json:"containers,omitempty"`
	ComesAndGoes bool           `toml:"comes_and_goes" json:"comes_and_goes,omitempty"`
}

type Device struct {
	ID          string   `toml:"id" json:"id"`
	MaxSlowdown *float64 `toml:"max_slowdown" json:"max_slowdown,omitempty"`
	Control     *bool    `toml:"control" json:"control,omitempty"`
}

func Parse(body string) (Spec, error) {
	var spec Spec
	metadata, err := toml.Decode(body, &spec)
	if err != nil {
		return Spec{}, err
	}
	if undecoded := metadata.Undecoded(); len(undecoded) > 0 {
		return Spec{}, fmt.Errorf("unknown machine field %q", undecoded[0].String())
	}
	return spec, spec.Validate()
}

func (s Spec) Validate() error {
	nodes := map[string]bool{}
	for _, node := range s.Nodes {
		if node.ID == "" {
			return errors.New("every [[nodes]] needs an id")
		}
		if nodes[node.ID] {
			return fmt.Errorf("node %s is declared twice", node.ID)
		}
		nodes[node.ID] = true
		listed := map[string]bool{}
		for _, uuid := range node.GPUs {
			if !strings.HasPrefix(uuid, "GPU-") || strings.TrimSpace(uuid) != uuid {
				return fmt.Errorf("node %s: %q is not a GPU UUID (GPU-..., as nvidia-smi -L prints it)", node.ID, uuid)
			}
			if listed[uuid] {
				return fmt.Errorf("node %s lists %s twice", node.ID, uuid)
			}
			listed[uuid] = true
		}
	}
	if err := s.validateHosts(); err != nil {
		return err
	}
	return s.validateStores()
}

func (s Spec) validateHosts() error {
	hosts := map[string]bool{}
	hostOf := map[string]string{}
	controllers := map[string]string{}
	for _, host := range s.Hosts {
		if host.ID == "" {
			return errors.New("every [[hosts]] needs an id")
		}
		if hosts[host.ID] {
			return fmt.Errorf("host %s is declared twice", host.ID)
		}
		hosts[host.ID] = true
		if len(host.Nodes) == 0 {
			return fmt.Errorf("host %s lists no nodes", host.ID)
		}
		for _, node := range host.Nodes {
			if node == "" {
				return fmt.Errorf("host %s lists an empty node id", host.ID)
			}
			if other, taken := hostOf[node]; taken {
				if other == host.ID {
					return fmt.Errorf("host %s lists node %s twice", host.ID, node)
				}
				return fmt.Errorf("node %s is on hosts %s and %s (a node belongs to at most one host)", node, other, host.ID)
			}
			hostOf[node] = host.ID
		}
		if host.Controller != "" {
			if other, taken := controllers[host.Controller]; taken {
				return fmt.Errorf("node %s controls hosts %s and %s (a controller runs on one host)", host.Controller, other, host.ID)
			}
			controllers[host.Controller] = host.ID
		}
		if err := checkSlowdown(host.MaxSlowdown); err != nil {
			return fmt.Errorf("host %s: %w", host.ID, err)
		}
		if host.FanSpeed < 0 || host.FanSpeed > 100 {
			return fmt.Errorf("host %s: fan_speed %d is not a percentage (1-100, or leave it out for the drivers' own control)", host.ID, host.FanSpeed)
		}
		vmids := map[int]string{}
		for _, node := range slices.Sorted(maps.Keys(host.Containers)) {
			vmid := host.Containers[node]
			switch {
			case !slices.Contains(host.Nodes, node):
				return fmt.Errorf("host %s: container %s is not one of its nodes", host.ID, node)
			case vmid <= 0:
				return fmt.Errorf("host %s: container %s has vmid %d", host.ID, node, vmid)
			case vmids[vmid] != "":
				return fmt.Errorf("host %s: nodes %s and %s are both container %d", host.ID, vmids[vmid], node, vmid)
			case host.Controller == "":
				return fmt.Errorf("host %s lists containers but no controller to trim them", host.ID)
			}
			vmids[vmid] = node
		}
	}
	gpuHost := map[string]string{}
	gpus := s.GPUs()
	for _, uuid := range slices.Sorted(maps.Keys(gpus)) {
		for _, node := range gpus[uuid] {
			host, ok := hostOf[node]
			if !ok {
				continue
			}
			if other, seen := gpuHost[uuid]; seen && other != host {
				pair := []string{other, host}
				slices.Sort(pair)
				return fmt.Errorf("%s is declared for nodes on hosts %s and %s (a GPU is in one host)", uuid, pair[0], pair[1])
			}
			gpuHost[uuid] = host
		}
	}
	for _, host := range s.Hosts {
		listed := map[string]bool{}
		for _, device := range host.Devices {
			switch {
			case device.ID == "":
				return fmt.Errorf("host %s: every [[hosts.devices]] needs an id", host.ID)
			case listed[device.ID]:
				return fmt.Errorf("host %s lists device %s twice", host.ID, device.ID)
			case device.ID != CPU && gpuHost[device.ID] != host.ID:
				return fmt.Errorf("host %s: device %q is neither %q nor a GPU declared for one of its nodes", host.ID, device.ID, CPU)
			}
			listed[device.ID] = true
			if device.MaxSlowdown != nil {
				if err := checkSlowdown(*device.MaxSlowdown); err != nil {
					return fmt.Errorf("host %s device %s: %w", host.ID, device.ID, err)
				}
			}
		}
	}
	return nil
}

func checkSlowdown(v float64) error {
	if math.IsNaN(v) || v < 0 || v >= MaxSlowdownLimit {
		return fmt.Errorf("max_slowdown %v is outside [0, %v)", v, MaxSlowdownLimit)
	}
	return nil
}

func (s Spec) GPUs() map[string][]string {
	out := map[string][]string{}
	for _, node := range s.Nodes {
		for _, uuid := range node.GPUs {
			out[uuid] = append(out[uuid], node.ID)
		}
	}
	for _, nodes := range out {
		sort.Strings(nodes)
	}
	return out
}

func (s Spec) NodeIDs() []string {
	var out []string
	for _, node := range s.Nodes {
		out = append(out, node.ID)
	}
	for _, host := range s.Hosts {
		out = append(out, host.Nodes...)
		if host.Controller != "" {
			out = append(out, host.Controller)
		}
	}
	for _, store := range s.Stores {
		out = append(out, store.Node)
	}
	sort.Strings(out)
	return slices.Compact(out)
}

func (h Host) Normalized() Host {
	h.Nodes = slices.Sorted(slices.Values(h.Nodes))
	h.Devices = slices.SortedFunc(slices.Values(h.Devices), func(a, b Device) int { return strings.Compare(a.ID, b.ID) })
	return h
}

type DevicePolicy struct {
	HostID      string  `json:"host_id"`
	DeviceID    string  `json:"device_id"`
	Kind        string  `json:"kind"`
	MaxSlowdown float64 `json:"max_slowdown"`
	Control     bool    `json:"control"`
	Controller  *string `json:"controller,omitempty"`
	FanSpeed    int     `json:"fan_speed,omitempty"`
}

func (p DevicePolicy) Controllable() bool { return p.Control && p.Controller != nil }

func (s Spec) DevicePolicies() []DevicePolicy {
	gpus := s.GPUs()
	var out []DevicePolicy
	for _, host := range s.Hosts {
		onHost := map[string]bool{}
		for _, node := range host.Nodes {
			onHost[node] = true
		}
		var uuids []string
		for uuid, nodes := range gpus {
			if slices.ContainsFunc(nodes, func(n string) bool { return onHost[n] }) {
				uuids = append(uuids, uuid)
			}
		}
		sort.Strings(uuids)
		overrides := map[string]Device{}
		for _, device := range host.Devices {
			overrides[device.ID] = device
		}
		var controller *string
		if host.Controller != "" {
			controller = &host.Controller
		}
		for _, id := range append(uuids, CPU) {
			policy := DevicePolicy{HostID: host.ID, DeviceID: id, Kind: "gpu", MaxSlowdown: host.MaxSlowdown, Control: true, Controller: controller}
			if id == CPU {
				policy.Kind = "cpu"
			} else {
				policy.FanSpeed = host.FanSpeed
			}
			if o, ok := overrides[id]; ok {
				if o.MaxSlowdown != nil {
					policy.MaxSlowdown = *o.MaxSlowdown
				}
				if o.Control != nil {
					policy.Control = *o.Control
				}
			}
			out = append(out, policy)
		}
	}
	return out
}
