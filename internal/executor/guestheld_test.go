package executor

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"kairo/internal/machine"
)

func TestTheRAMHeldInTheAgentsVMIsItsRunningAttemptsHeld(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	if _, _, ok := e.GuestHeld(); ok {
		t.Fatal("held told for an executor that runs no wslc")
	}
	e.Kind = "wslc"
	root := filepath.Join(t.TempDir(), "store")
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root, Containers: true}, fs: localStoreFS{}, usable: true}}
	if _, _, ok := e.GuestHeld(); ok {
		t.Fatal("held told with its session unknown")
	}
	if err := os.MkdirAll(engineBase(root), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineSession(engineBase(root), "wslc-cli-admin-admin"); err != nil {
		t.Fatal(err)
	}
	if session, held, ok := e.GuestHeld(); !ok || held != 0 || session != "wslc-cli-admin-admin" {
		t.Fatalf("nothing running: %s %d %v", session, held, ok)
	}
	for id, current := range map[string]int64{"att_1": 3 << 30, "att_2": 1 << 30} {
		runDir := filepath.Join(e.containerDir(id), "run")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeRAMHeld(runDir, current, current)
		e.running[id] = 1
	}
	if _, held, ok := e.GuestHeld(); !ok || held != 4<<30 {
		t.Fatalf("held %d %v", held, ok)
	}
	e.running["att_3"] = 1
	if _, _, ok := e.GuestHeld(); ok {
		t.Fatal("held told with a running attempt's unknown")
	}
}
