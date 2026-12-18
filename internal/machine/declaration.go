package machine

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
)

const DeclarationFile = "host.toml"

type Declaration struct {
	GPUs   []string `toml:"gpus" json:"gpus"`
	Host   *Host    `toml:"host" json:"host,omitempty"`
	Stores []Store  `toml:"stores" json:"stores"`
	LetGo  []string `toml:"let_go" json:"let_go,omitempty"`
}

func DeclarationHash(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func ParseDeclaration(body, nodeID string) (Declaration, error) {
	var d Declaration
	metadata, err := toml.Decode(body, &d)
	if err != nil {
		return Declaration{}, err
	}
	if undecoded := metadata.Undecoded(); len(undecoded) > 0 {
		return Declaration{}, fmt.Errorf("unknown field %q", undecoded[0].String())
	}
	if !metadata.IsDefined("gpus") {
		return Declaration{}, errors.New("gpus is missing: a declaration names its GPUs first (gpus = [] for none), so an empty or half-written file is not read as one")
	}
	return d.Of(nodeID)
}

func (d Declaration) Of(nodeID string) (Declaration, error) {
	if nodeID == "" {
		return Declaration{}, errors.New("a declaration is a node's: its node id is missing")
	}
	out := Declaration{GPUs: append([]string{}, d.GPUs...), Stores: make([]Store, 0, len(d.Stores))}
	for _, id := range d.LetGo {
		if slices.ContainsFunc(d.Stores, func(s Store) bool { return s.ID == id }) {
			return Declaration{}, fmt.Errorf("let_go names store %s, which is declared", id)
		}
		if !slices.Contains(out.LetGo, id) {
			out.LetGo = append(out.LetGo, id)
		}
	}
	if d.Host != nil {
		host := *d.Host
		if host.ID == "" {
			return Declaration{}, errors.New("[host] needs an id")
		}
		for _, node := range host.Nodes {
			if node != nodeID {
				return Declaration{}, fmt.Errorf("host %s: nodes lists %s, but a host declares only the node it runs (%s)", host.ID, node, nodeID)
			}
		}
		host.Nodes = []string{nodeID}
		host.Devices = slices.Clone(host.Devices)
		host.Containers = maps.Clone(host.Containers)
		out.Host = &host
	}
	for _, store := range d.Stores {
		if store.Node != "" && store.Node != nodeID {
			return Declaration{}, fmt.Errorf("store %s: node %s is another node (this is %s's declaration)", store.ID, store.Node, nodeID)
		}
		if wholeDisk(store.Root) {
			return Declaration{}, fmt.Errorf("store %s: root %s is a whole disk: declare a directory on it", store.ID, store.Root)
		}
		store.Node = nodeID
		store.MoveWait, store.MoveIdentity = "", ""
		out.Stores = append(out.Stores, store)
	}
	return out, out.Spec(nodeID).Validate()
}

func wholeDisk(root string) bool {
	r := strings.TrimRight(strings.ReplaceAll(root, `\`, "/"), "/")
	return r == "" || len(r) == 2 && r[1] == ':'
}

func (d Declaration) Spec(nodeID string) Spec {
	spec := Spec{Stores: slices.Clone(d.Stores)}
	if len(d.GPUs) != 0 {
		spec.Nodes = []Node{{ID: nodeID, GPUs: slices.Clone(d.GPUs)}}
	}
	if d.Host != nil {
		spec.Hosts = []Host{*d.Host}
	}
	return spec
}

func (s Spec) Part(nodeID string) (Declaration, error) {
	d := Declaration{GPUs: []string{}, Stores: []Store{}}
	for _, node := range s.Nodes {
		if node.ID == nodeID {
			d.GPUs = append(d.GPUs, node.GPUs...)
		}
	}
	for _, host := range s.Hosts {
		if !slices.Contains(host.Nodes, nodeID) {
			continue
		}
		if len(host.Nodes) != 1 {
			return Declaration{}, fmt.Errorf("host %s has nodes %s: a host of several nodes is not declared by one of them", host.ID, strings.Join(host.Nodes, ", "))
		}
		h := host
		d.Host = &h
	}
	for _, store := range s.Stores {
		if store.Node == nodeID {
			store.MoveWait, store.MoveIdentity = "", ""
			d.Stores = append(d.Stores, store)
		}
	}
	return d, nil
}

func (s Spec) WithPart(nodeID string, d Declaration) (Spec, error) {
	if _, err := s.Part(nodeID); err != nil {
		return Spec{}, err
	}
	out := Spec{}
	for _, node := range s.Nodes {
		if node.ID != nodeID {
			out.Nodes = append(out.Nodes, node)
		}
	}
	for _, host := range s.Hosts {
		if !slices.Contains(host.Nodes, nodeID) {
			out.Hosts = append(out.Hosts, host)
		}
	}
	for _, store := range s.Stores {
		if store.Node != nodeID {
			out.Stores = append(out.Stores, store)
		}
	}
	part := d.Spec(nodeID)
	out.Nodes = append(out.Nodes, part.Nodes...)
	out.Hosts = append(out.Hosts, part.Hosts...)
	out.Stores = append(out.Stores, part.Stores...)
	return out, nil
}

func (s Spec) HeldElsewhere(nodeID string, d Declaration) error {
	held := map[string]bool{}
	for _, node := range s.Nodes {
		if node.ID == nodeID {
			for _, uuid := range node.GPUs {
				held[uuid] = true
			}
		}
	}
	for _, uuid := range d.GPUs {
		if held[uuid] {
			continue
		}
		for _, node := range s.Nodes {
			if node.ID != nodeID && slices.Contains(node.GPUs, uuid) {
				return fmt.Errorf("%s is declared for node %s: it is let go there first (in %s's own declaration, or by forgetting it)", uuid, node.ID, node.ID)
			}
		}
	}
	for _, store := range d.Stores {
		for _, other := range s.Stores {
			if other.ID == store.ID && other.Node != nodeID {
				return fmt.Errorf("store id %s is node %s's store: name this one another way", store.ID, other.Node)
			}
		}
	}
	if d.Host != nil {
		for _, host := range s.Hosts {
			if host.ID == d.Host.ID && !slices.Contains(host.Nodes, nodeID) {
				return fmt.Errorf("host id %s is declared with nodes %s: name this host another way", host.ID, strings.Join(host.Nodes, ", "))
			}
		}
	}
	return nil
}

func SamePart(a, b Declaration) bool {
	return formatDeclaration(a, true) == formatDeclaration(b, true)
}

func FormatDeclaration(d Declaration) string {
	return formatDeclaration(d, false)
}

func formatDeclaration(d Declaration, canonical bool) string {
	var b strings.Builder
	gpus := slices.Clone(d.GPUs)
	if canonical {
		slices.Sort(gpus)
	}
	quoted := make([]string, 0, len(gpus))
	for _, uuid := range gpus {
		quoted = append(quoted, tomlString(uuid))
	}
	fmt.Fprintf(&b, "gpus = [%s]\n", strings.Join(quoted, ", "))
	if len(d.LetGo) != 0 {
		letGo := slices.Clone(d.LetGo)
		if canonical {
			slices.Sort(letGo)
		}
		for i, id := range letGo {
			letGo[i] = tomlString(id)
		}
		fmt.Fprintf(&b, "let_go = [%s]\n", strings.Join(letGo, ", "))
	}
	if h := d.Host; h != nil {
		host := h.Normalized()
		fmt.Fprintf(&b, "\n[host]\nid = %s\n", tomlString(host.ID))
		if host.Controller != "" {
			fmt.Fprintf(&b, "controller = %s\n", tomlString(host.Controller))
		}
		if host.MaxSlowdown != 0 {
			fmt.Fprintf(&b, "max_slowdown = %s\n", tomlFloat(host.MaxSlowdown))
		}
		if host.FanSpeed != 0 {
			fmt.Fprintf(&b, "fan_speed = %d\n", host.FanSpeed)
		}
		if host.ComesAndGoes {
			b.WriteString("comes_and_goes = true\n")
		}
		if len(host.Containers) != 0 {
			b.WriteString("\n[host.containers]\n")
			for _, node := range slices.Sorted(maps.Keys(host.Containers)) {
				fmt.Fprintf(&b, "%s = %d\n", tomlString(node), host.Containers[node])
			}
		}
		for _, device := range host.Devices {
			fmt.Fprintf(&b, "\n[[host.devices]]\nid = %s\n", tomlString(device.ID))
			if device.MaxSlowdown != nil {
				fmt.Fprintf(&b, "max_slowdown = %s\n", tomlFloat(*device.MaxSlowdown))
			}
			if device.Control != nil {
				fmt.Fprintf(&b, "control = %t\n", *device.Control)
			}
		}
	}
	stores := slices.Clone(d.Stores)
	if canonical {
		slices.SortFunc(stores, func(x, y Store) int { return strings.Compare(x.ID, y.ID) })
	}
	for _, raw := range stores {
		store := raw.Normalized()
		fmt.Fprintf(&b, "\n[[stores]]\nid = %s\nclass = %s\n", tomlString(store.ID), tomlString(store.Class))
		if store.Executor != "" {
			fmt.Fprintf(&b, "executor = %s\n", tomlString(store.Executor))
		}
		fmt.Fprintf(&b, "root = %s\nfilesystem = %s\n", tomlString(store.Root), tomlString(store.Filesystem))
		if store.Backend != StoreBackendLocalFS {
			fmt.Fprintf(&b, "backend = %s\n", tomlString(store.Backend))
		}
		if store.ReserveFreeBytes != 0 {
			fmt.Fprintf(&b, "reserve_free_bytes = %d\n", store.ReserveFreeBytes)
		}
		if store.MovedFrom != "" {
			fmt.Fprintf(&b, "moved_from = %s\n", tomlString(store.MovedFrom))
		}
		if store.Drain {
			b.WriteString("drain = true\n")
		}
		if store.Containers {
			b.WriteString("containers = true\n")
		}
	}
	return b.String()
}

func tomlString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case r < 0x20 || r == 0x7f:
			fmt.Fprintf(&b, "\\u%04x", r)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func tomlFloat(v float64) string {
	s := strconv.FormatFloat(v, 'g', -1, 64)
	if !strings.ContainsAny(s, ".eEn") {
		s += ".0"
	}
	return s
}
