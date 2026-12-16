package main

import (
	"net/http"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestStoreStatusPrintsStoresAndKeptScratch(t *testing.T) {
	gib := func(n int64) *int64 { v := n << 30; return &v }
	problem, kept, reason, since := "root E:/kairo is not on filesystem E:", "2026-11-03T01:02:03Z", "exit 1", "2026-11-03T04:05:06Z"
	warm := 45.3
	stores := []store.StoreStatus{
		{Store: machine.Store{ID: "e-durable", Class: "durable", Node: "win", Root: "E:/kairo", Filesystem: "E:"}, State: "unusable", Problem: &problem, Kept: []store.KeptScratch{},
			CopyBytes: 6 << 30, Copies: 3, Damaged: []store.DamagedCopy{{ObjectID: "obj_9", Path: "E:/kairo/objects/202611/obj_9.tar.zst", Problem: "read back as 9 bytes", CheckedAt: since}}},
		{Store: machine.Store{ID: "pool", Class: "volatile", Node: "host-a", Root: "/srv/kairo", Filesystem: "/"}, State: "ready",
			TemperatureC: &warm, TotalBytes: gib(300), FreeBytes: gib(100), ScratchActiveBytes: 2 << 30, ScratchKeptBytes: 1 << 30, OutputBytes: 3 << 30, Outputs: 2, ExternalBytes: gib(194), UnrecordedPacks: 2, UnrecordedPackBytes: 3 << 30,
			Kept:    []store.KeptScratch{{AttemptID: "att_1", ExecutionID: "exe_1", Task: "neo/train/run", Path: "/srv/kairo/scratch/att_1", Bytes: gib(1), KeptAt: &kept, Reason: &reason}},
			Missing: []store.KeptScratch{{AttemptID: "att_2", ExecutionID: "exe_2", Task: "neo/train/gone", Path: "/srv/kairo/scratch/att_2", MissingAt: &since}}},
		{Store: machine.Store{ID: "wsl", Class: "volatile", Node: "win", Executor: "wsl-exec", Root: "/var/tmp/kairo", Filesystem: "D:", Containers: true}, State: "unknown", EngineBytes: 5 << 30, Kept: []store.KeptScratch{}},
	}
	server := fakeAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/stores" {
			http.NotFound(w, r)
			return
		}
		writeJSONResponse(w, http.StatusOK, map[string]any{"stores": stores})
	}))
	defer server.Close()
	out, err := captureStdout(t, func() error { return run([]string{"store", "status", "--api", server.URL}) })
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"STORE      CLASS     NODE          STATE     ROOT            FILESYSTEM  TEMP  TOTAL    FREE     ACTIVE  KEPT   OUTPUTS    PACKS  COPIES     PINNED  INPUTS  RAW  CONTAINERS  EXTERNAL",
		"e-durable  durable   win           unusable  E:/kairo        E:          -     -        -        0 B     0 B    0 B        0 B    6 GiB (3)  0 B     0 B     0 B  -           -",
		"pool       volatile  host-a        ready     /srv/kairo      /           45C   300 GiB  100 GiB  2 GiB   1 GiB  3 GiB (2)  0 B    0 B        0 B     0 B     0 B  -           194 GiB",
		"wsl        volatile  win/wsl-exec  unknown   /var/tmp/kairo  D:          -     -        -        0 B     0 B    0 B        0 B    0 B        0 B     0 B     0 B  5 GiB       -",
		"damaged copies on e-durable (read back unlike their pack; nothing was deleted):",
		"obj_9   2026-11-03T04:05:06Z  E:/kairo/objects/202611/obj_9.tar.zst  read back as 9 bytes",
		"e-durable: root E:/kairo is not on filesystem E:",
		"kept scratch on pool:",
		"att_1    neo/train/run  1 GiB  2026-11-03T01:02:03Z  exit 1  /srv/kairo/scratch/att_1",
		"missing scratch on pool (no longer found under the root; Kairo did not delete it):",
		"att_2    neo/train/gone  2026-11-03T04:05:06Z  /srv/kairo/scratch/att_2",
		"pool: 2 pack(s) in packs/ that no record needs (3 GiB)",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
}

func TestStoreStatusAgainstAnOlderDaemon(t *testing.T) {
	server := fakeAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }))
	defer server.Close()
	err := run([]string{"store", "status", "--api", server.URL})
	if err == nil || !strings.Contains(err.Error(), "the daemon does not know stores") {
		t.Fatalf("older daemon: %v", err)
	}
}
