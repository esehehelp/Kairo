package machine

import (
	"strings"
	"testing"
)

func TestADeclarationIsOfItsOwnNodeOnly(t *testing.T) {
	d, err := ParseDeclaration(`
gpus = ["GPU-1"]

[host]
id = "box"
max_slowdown = 0.05

[[stores]]
id = "box-d"
class = "volatile"
root = "D:/kairo"
filesystem = "D:"
`, "box-node")
	if err != nil {
		t.Fatal(err)
	}
	if d.Stores[0].Node != "box-node" || len(d.Host.Nodes) != 1 || d.Host.Nodes[0] != "box-node" || len(d.GPUs) != 1 {
		t.Fatalf("its node not filled in: %+v %+v", d.Stores, d.Host)
	}
	for body, want := range map[string]string{
		"gpus = []\n[[stores]]\nid = \"x\"\nclass = \"volatile\"\nnode = \"other\"\nroot = \"D:/x\"\nfilesystem = \"D:\"\n": "another node",
		"gpus = []\n[host]\nid = \"box\"\nnodes = [\"other\"]\n":                                                            "declares only the node it runs",
		"gpus = []\n[host]\nmax_slowdown = 0.05\n":                                                                          "[host] needs an id",
		"gpus = []\n[host]\nid = \"box\"\ncontroller = \"c\"\n[host.containers]\nother = 101\n":                             "not one of its nodes",
		"gpus = [\"GPU-1\"]\n[host]\nid = \"box\"\n[[host.devices]]\nid = \"GPU-9\"\n":                                      "neither",
		"gpus = [\"gpu-1\"]\n": "not a GPU UUID",
		"wat = 1\n":            "unknown field",
		"gpus = []\n[[stores]]\nid = \"x\"\nclass = \"volatile\"\nroot = \"D:/\"\nfilesystem = \"D:\"\n": "a whole disk",
		"gpus = []\n[[stores]]\nid = \"x\"\nclass = \"volatile\"\nroot = \"/\"\nfilesystem = \"/\"\n":    "a whole disk",
		"":                       "gpus is missing",
		"# only a comment\n":     "gpus is missing",
		"[host]\nid = \"box\"\n": "gpus is missing",
		"gpus = []\nlet_go = [\"x\"]\n[[stores]]\nid = \"x\"\nclass = \"volatile\"\nroot = \"D:/x\"\nfilesystem = \"D:\"\n": "let_go names store x",
	} {
		if _, err := ParseDeclaration(body, "box-node"); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v (want %q)", body, err, want)
		}
	}
	if _, err := ParseDeclaration("gpus = []\n", ""); err == nil {
		t.Fatal("a declaration of no node")
	}
	if d, err := ParseDeclaration("gpus = []\nlet_go = [\"old\", \"old\"]\n", "box-node"); err != nil || len(d.LetGo) != 1 || len(d.Stores) != 0 || d.Host != nil {
		t.Fatalf("a declaration of nothing but stores to let go: %+v %v", d, err)
	}
}

func twoNodeSpec() Spec {
	return Spec{
		Nodes: []Node{{ID: "a", GPUs: []string{"GPU-a"}}, {ID: "b", GPUs: []string{"GPU-b"}}},
		Hosts: []Host{{ID: "ha", Nodes: []string{"a"}}, {ID: "hb", Nodes: []string{"b"}, Controller: "cb"}},
		Stores: []Store{
			{ID: "sa", Class: StoreVolatile, Node: "a", Root: "/srv/a", Filesystem: "/srv"},
			{ID: "sb", Class: StoreVolatile, Node: "b", Root: "/srv/b", Filesystem: "/srv"},
		},
	}
}

func TestANodesPartIsReplacedAndTheOthersKept(t *testing.T) {
	spec := twoNodeSpec()
	part, err := spec.Part("a")
	if err != nil || len(part.GPUs) != 1 || part.Host == nil || part.Host.ID != "ha" || len(part.Stores) != 1 || part.Stores[0].ID != "sa" {
		t.Fatalf("a's part: %+v %v", part, err)
	}
	next := Declaration{GPUs: []string{}, Host: &Host{ID: "ha2", Nodes: []string{"a"}, MaxSlowdown: 0.1},
		Stores: []Store{{ID: "sa2", Class: StoreDurable, Node: "a", Root: "/data/a", Filesystem: "/data"}}}
	merged, err := spec.WithPart("a", next)
	if err != nil {
		t.Fatal(err)
	}
	if err = merged.Validate(); err != nil {
		t.Fatal(err)
	}
	before, _ := spec.Part("b")
	after, _ := merged.Part("b")
	if !SamePart(before, after) {
		t.Fatalf("b's part changed:\n%s\n%s", FormatDeclaration(before), FormatDeclaration(after))
	}
	if got, _ := merged.Part("a"); !SamePart(got, next) {
		t.Fatalf("a's part is not what it declared:\n%s", FormatDeclaration(got))
	}
	if gpus := merged.GPUs(); len(gpus) != 1 || gpus["GPU-b"][0] != "b" {
		t.Fatalf("GPUs after a let its GPU go: %v", gpus)
	}
}

func TestAHostOfSeveralNodesIsNotDeclaredByOneOfThem(t *testing.T) {
	spec := Spec{Hosts: []Host{{ID: "h", Nodes: []string{"a", "b"}}}}
	if _, err := spec.Part("a"); err == nil || !strings.Contains(err.Error(), "several nodes") {
		t.Fatalf("part of a host of two nodes: %v", err)
	}
	if _, err := spec.WithPart("a", Declaration{}); err == nil {
		t.Fatal("replaced one node's part of a host of two nodes")
	}
}

func TestWhatAnotherNodeHoldsIsNotTaken(t *testing.T) {
	spec := twoNodeSpec()
	for want, d := range map[string]Declaration{
		"declared for node b":   {GPUs: []string{"GPU-b"}},
		"node b's store":        {Stores: []Store{{ID: "sb", Class: StoreVolatile, Node: "a", Root: "/srv/x", Filesystem: "/srv"}}},
		"declared with nodes b": {Host: &Host{ID: "hb", Nodes: []string{"a"}}},
	} {
		if err := spec.HeldElsewhere("a", d); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", want, err)
		}
	}
	own, _ := spec.Part("a")
	if err := spec.HeldElsewhere("a", own); err != nil {
		t.Fatalf("a's own part: %v", err)
	}
}

func TestAFormattedDeclarationReadsBackTheSame(t *testing.T) {
	slow, zero, no := 0.1, 0.0, false
	d := Declaration{
		GPUs: []string{"GPU-2", "GPU-1"},
		Host: &Host{ID: "box", Nodes: []string{"n"}, Controller: "box-controller", MaxSlowdown: 0.05, FanSpeed: 100, ComesAndGoes: true,
			Devices:    []Device{{ID: "GPU-1", MaxSlowdown: &slow}, {ID: CPU, Control: &no}, {ID: "GPU-2", MaxSlowdown: &zero}},
			Containers: map[string]int{"n": 101}},
		Stores: []Store{
			{ID: "e", Class: StoreDurable, Node: "n", Root: `E:\kairo`, Filesystem: "E:", ReserveFreeBytes: 1 << 30, Drain: true},
			{ID: "f", Class: StoreVolatile, Node: "n", Executor: "wslc", Root: "F:/v", Filesystem: "F:", Containers: true, MovedFrom: "F:/old"},
		},
		LetGo: []string{"g"},
	}
	want, err := d.Of("n")
	if err != nil {
		t.Fatal(err)
	}
	text := FormatDeclaration(want)
	if !strings.Contains(text, `root = "E:\\kairo"`) || !strings.Contains(text, "max_slowdown = 0.0\n") || strings.Contains(text, "node =") || !strings.Contains(text, "let_go = [\"g\"]\n") || !strings.Contains(text, "comes_and_goes = true\n") {
		t.Fatalf("written as:\n%s", text)
	}
	got, err := ParseDeclaration(text, "n")
	if err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	if !SamePart(got, want) {
		t.Fatalf("read back otherwise:\n%s\n%s", text, FormatDeclaration(got))
	}
	if tomlString("a\"b\\c\x01") != `"a\"b\\c\u0001"` {
		t.Fatalf("escaped as %s", tomlString("a\"b\\c\x01"))
	}
}
