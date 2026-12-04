package machine

import (
	"strings"
	"testing"
)

const stores = `
[[stores]]
id = "e-durable"
class = "durable"
node = "win"
root = "E:/kairo"
filesystem = "E:"
backend = "local-fs"
reserve_free_bytes = 214748364800

[[stores]]
id = "win-scratch"
class = "volatile"
node = "win"
executor = "win-local"
root = "F:/kairo/scratch-root"
filesystem = "F:"

[[stores]]
id = "host-a-pool"
class = "volatile"
node = "host-a-train"
root = "/srv/kairo"
filesystem = "/"
`

func TestStoresParse(t *testing.T) {
	spec, err := Parse(nodes + stores)
	if err != nil {
		t.Fatal(err)
	}
	if len(spec.Stores) != 3 {
		t.Fatalf("stores: %+v", spec.Stores)
	}
	e := spec.Stores[0]
	if e.ID != "e-durable" || e.Class != StoreDurable || e.Node != "win" || e.Root != "E:/kairo" || e.Filesystem != "E:" || e.Backend != StoreBackendLocalFS || e.ReserveFreeBytes != 200<<30 {
		t.Fatalf("e-durable: %+v", e)
	}
	if w := spec.Stores[1]; w.Executor != "win-local" || w.Backend != "" || w.Normalized().Backend != StoreBackendLocalFS {
		t.Fatalf("win-scratch: %+v", w)
	}
	ids := spec.NodeIDs()
	if strings.Join(ids, ",") != "host-a-infer,host-a-train,win" {
		t.Fatalf("node ids %v", ids)
	}
}

func TestStoreValidation(t *testing.T) {
	store := func(fields string) string { return "[[stores]]\n" + fields }
	base := "id = \"s\"\nclass = \"volatile\"\nnode = \"win\"\nfilesystem = \"D:\"\n"
	for _, c := range []struct{ name, stores, want string }{
		{"no id", store("class = \"volatile\"\nnode = \"win\"\nroot = \"D:/k\"\nfilesystem = \"D:\"\n"), "needs an id"},
		{"twice", store(base+"root = \"D:/a\"\n") + store(base+"root = \"D:/b\"\n"), "store s is declared twice"},
		{"class", store("id = \"s\"\nclass = \"fast\"\nnode = \"win\"\nroot = \"D:/k\"\nfilesystem = \"D:\"\n"), `class "fast" is neither`},
		{"backend", store(base + "root = \"D:/k\"\nbackend = \"s3\"\n"), `backend "s3" is not supported`},
		{"no node", store("id = \"s\"\nclass = \"volatile\"\nroot = \"D:/k\"\nfilesystem = \"D:\"\n"), "needs a node"},
		{"relative root", store(base + "root = \"kairo\"\n"), "is not an absolute path"},
		{"drive without slash", store(base + "root = \"D:kairo\"\n"), "is not an absolute path"},
		{"dot dot", store(base + "root = \"D:/k/../x\"\n"), "contains .."},
		{"no filesystem", store("id = \"s\"\nclass = \"volatile\"\nnode = \"win\"\nroot = \"D:/k\"\n"), "needs a filesystem"},
		{"negative reserve", store(base + "root = \"D:/k\"\nreserve_free_bytes = -1\n"), "reserve_free_bytes is negative"},
		{"nested", store(base+"root = \"D:/k\"\n") + store("id = \"t\"\nclass = \"durable\"\nnode = \"win\"\nfilesystem = \"D:\"\nroot = \"d:\\\\K\\\\inner\"\n"), "nested roots"},
		{"unknown field", store(base + "root = \"D:/k\"\nsize = 3\n"), "unknown machine field"},
		{"dot spelling", store(base+"root = \"D:/k\"\n") + durable("D:/./k//"), "nested roots"},
		{"case", store(base+"root = \"D:/k\"\n") + durable("d:/K"), "nested roots"},
		{"with and without executor", store(base+"root = \"D:/k\"\n") + named("D:/k/inner"), "nested roots"},
		{"trailing dot", store(base + "root = \"D:/k.\"\n"), "ending in a dot or a space"},
		{"trailing space", store(base + "root = \"D:/k /x\"\n"), "ending in a dot or a space"},
		{"short name", store(base + "root = \"D:/PROGRA~1/k\"\n"), "reads as another"},
		{"stream", store(base + "root = \"D:/k:stream\"\n"), "reads as another"},
		{"POSIX whitespace", store(base + "root = \"/srv/my scratch\"\n"), "whitespace or a backslash"},
		{"POSIX backslash", store(base + "root = \"/srv/a\\\\b\"\n"), "whitespace or a backslash"},
		{"control character", store(base + "root = \"D:/k\\u0001\"\n"), "control character"},
		{"moved from a POSIX path", store(base + "root = \"D:/_k\"\nmoved_from = \"/srv/k\"\n"), "not paths of one kind"},
		{"moved into itself", store(base + "root = \"D:/k/inner\"\nmoved_from = \"D:/k\"\n"), "one inside the other"},
		{"moved from a relative path", store(base + "root = \"D:/_k\"\nmoved_from = \"k\"\n"), "moved_from: root \"k\" is not an absolute path"},
		{"durable containers", store("id = \"s\"\nclass = \"durable\"\nnode = \"win\"\nfilesystem = \"D:\"\nroot = \"D:/k\"\ncontainers = true\n"), "only a volatile store holds a node's containers"},
		{"two containers stores", store(base+"root = \"D:/k\"\ncontainers = true\n") + store("id = \"t\"\nclass = \"volatile\"\nnode = \"win\"\nfilesystem = \"F:\"\nroot = \"F:/k\"\ncontainers = true\n"), "stores s and t both hold node win's containers"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse(nodes + c.stores)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v, want %q", err, c.want)
			}
		})
	}
	other := store("id = \"t\"\nclass = \"durable\"\nnode = \"host-a-train\"\nfilesystem = \"/\"\nroot = \"/k\"\n")
	if _, err := Parse(nodes + store(base+"root = \"/k\"\n") + other); err != nil {
		t.Fatalf("one root on two nodes: %v", err)
	}
	if _, err := Parse(nodes + store(base+"root = \"D:/k\"\n") + durable("D:/kept")); err != nil {
		t.Fatalf("roots side by side: %v", err)
	}
	if spec, err := Parse(nodes + store(base+"root = \"D:/k\"\ncontainers = true\n") + other); err != nil || !spec.Stores[0].Containers {
		t.Fatalf("a store holding containers: %+v %v", spec.Stores, err)
	}
	for _, from := range []string{"D:/kairo-store", "d:/_K", "F:/_kairo-volatile"} {
		spec, err := Parse(nodes + store(base+"root = \"D:/_k\"\nmoved_from = \""+from+"\"\n"))
		if err != nil || spec.Stores[0].MovedFrom != from {
			t.Fatalf("moved_from %s: %+v %v", from, spec.Stores, err)
		}
	}
}

func TestRebasePath(t *testing.T) {
	for _, c := range []struct{ p, from, to, want string }{
		{`D:\kairo-store\scratch\att_1`, "D:/kairo-store", "D:/_kairo-volatile", `D:\_kairo-volatile\scratch\att_1`},
		{"E:/kairo/objects/202611/obj_1.tar.zst", "E:/kairo", "E:/_kairo-durable", "E:/_kairo-durable/objects/202611/obj_1.tar.zst"},
		{`d:\KAIRO\Packs\x`, "D:/kairo/", `D:\_k`, `D:\_k\Packs\x`},
		{"D:/kairo-store", "D:/kairo-store", "D:/_kairo-volatile", "D:/_kairo-volatile"},
		{"/srv/kairo-store/outputs/run_1", "/srv/kairo-store", "/srv/_kairo", "/srv/_kairo/outputs/run_1"},
		{"/srv/kairo-store/./outputs//run_1", "/srv/kairo-store", "/srv/_kairo", "/srv/_kairo/outputs/run_1"},
	} {
		if got, ok := RebasePath(c.p, c.from, c.to); !ok || got != c.want {
			t.Errorf("RebasePath(%q, %q, %q) = %q %v, want %q", c.p, c.from, c.to, got, ok, c.want)
		}
	}
	for _, c := range [][3]string{
		{"D:/kairo-store2/x", "D:/kairo-store", "D:/_k"},
		{"E:/kairo/x", "D:/kairo", "D:/_k"},
		{"/data/in", "/srv/kairo-store", "/srv/_k"},
	} {
		if got, ok := RebasePath(c[0], c[1], c[2]); ok {
			t.Errorf("RebasePath(%q, %q, %q) = %q, want not under the root", c[0], c[1], c[2], got)
		}
	}
}

func durable(root string) string {
	return "[[stores]]\nid = \"t\"\nclass = \"durable\"\nnode = \"win\"\nfilesystem = \"D:\"\nroot = \"" + root + "\"\n"
}

func named(root string) string {
	return "[[stores]]\nid = \"w\"\nclass = \"volatile\"\nnode = \"win\"\nexecutor = \"win-local\"\nfilesystem = \"D:\"\nroot = \"" + root + "\"\n"
}

func TestStoreRootKey(t *testing.T) {
	for root, want := range map[string]string{
		"E:/data": "e:/data", `E:\Data\`: "e:/data", "e:/./data//x/": "e:/data/x", "E:/": "e:/", "E:": "e:/",
		"/mnt/e/Data": "/mnt/e/Data", "/srv//Kairo/./x/": "/srv/Kairo/x", "/": "/",
	} {
		if got := StoreRootKey(root); got != want {
			t.Errorf("%q: %q, want %q", root, got, want)
		}
	}
	for _, c := range []struct {
		p, root string
		want    bool
	}{
		{"E:/k", "E:/k", true}, {`e:\K\scratch\x`, "E:/k", true}, {"E:/kept", "E:/k", false}, {"E:/k", "E:/", true}, {"/srv/x", "/", true}, {"/mnt/e/k/a", "E:/k", false},
	} {
		if got := PathUnder(c.p, c.root); got != c.want {
			t.Errorf("PathUnder(%q, %q) = %v", c.p, c.root, got)
		}
	}
	for _, c := range []struct {
		p, root, id string
		want        bool
	}{
		{`E:\k\scratch\att_1`, "E:/k/", "att_1", true},
		{"/srv/k/scratch/att_1", "/srv/k", "att_1", true},
		{"/srv/k/scratch/att_1/x", "/srv/k", "att_1", false},
		{"/srv/k/scratch/../../durable", "/srv/k", "att_1", false},
		{"/srv/k/scratch", "/srv/k", "", false},
		{"/srv/k/scratch/..", "/srv/k", "..", false},
		{"/srv/durable/scratch/att_1", "/srv/k", "att_1", false},
	} {
		if got := IsScratchDir(c.p, c.root, c.id); got != c.want {
			t.Errorf("IsScratchDir(%q, %q, %q) = %v", c.p, c.root, c.id, got)
		}
	}
}

func TestStoreRootIsAbsolute(t *testing.T) {
	for root, want := range map[string]bool{
		"E:/kairo": true, `E:\kairo`: true, "/srv/kairo": true, "e:/": true,
		"kairo": false, "E:kairo": false, "": false, "1:/x": false, `\\server\share`: false,
	} {
		if got := StoreRootIsAbsolute(root); got != want {
			t.Errorf("%q: %v, want %v", root, got, want)
		}
	}
}
