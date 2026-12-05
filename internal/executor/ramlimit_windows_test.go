package executor

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestTheRAMHeldIsWrittenWhileTheAgentHasItOpen(t *testing.T) {
	base := t.TempDir()
	runDir := filepath.Join(base, "run")
	if err := os.Mkdir(runDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeRAMHeld(runDir, 1, 2)
	f, err := os.Open(filepath.Join(runDir, ramHeldName))
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(60 * time.Millisecond)
		_ = f.Close()
	}()
	writeRAMHeld(runDir, 3, 4)
	if current, peak, ok := readRAMHeld(base); !ok || current != 3 || peak != 4 {
		t.Fatalf("held %d %d %v, want 3 4", current, peak, ok)
	}
	if entries, err := os.ReadDir(runDir); err != nil || len(entries) != 1 {
		t.Fatalf("run dir: %v %v", entries, err)
	}
}
