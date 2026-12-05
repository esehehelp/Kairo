package main

import (
	"debug/elf"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestTheLinuxBinaryIsStatic(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the whole program")
	}
	out := filepath.Join(t.TempDir(), "kairo")
	build := exec.Command("go", "build", "-o", out, ".")
	build.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	if body, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, body)
	}
	f, err := elf.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP || p.Type == elf.PT_DYNAMIC {
			t.Fatalf("the Linux binary is linked dynamically (%s): it runs as the init of attempts' containers, whose images may have no C library", p.Type)
		}
	}
}
