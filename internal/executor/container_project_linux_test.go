package executor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"kairo/internal/incusproject"
)

func TestTheRunnerMakesItsInstanceInTheProjectItsSpecNames(t *testing.T) {
	previousExec, previousName := incusExec, incusproject.Name
	t.Cleanup(func() { incusExec, incusproject.Name = previousExec, previousName })
	var asked [][]string
	incusExec = func(_ context.Context, _ []byte, args ...string) ([]byte, string, error) {
		asked = append(asked, args)
		switch {
		case slices.Contains(args, "remote"):
			return []byte(`{"kairo-docker-io":{"Addr":"https://docker.io","Protocol":"oci"}}`), "", nil
		case slices.Contains(args, "init"):
			return nil, "stop here", errors.New("exit status 1")
		}
		return nil, "", nil
	}
	dir := t.TempDir()
	spec := containerSpec{Instance: "kairo-att-1", AttemptID: "att_1", Project: "kairo", RunDir: dir, Argv: []string{"true"}, Runtime: "incus",
		Image: "docker.io/library/python@sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b"}
	body, _ := json.Marshal(spec)
	specPath := filepath.Join(dir, "spec.json")
	if err := os.WriteFile(specPath, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if exit := ociRun(specPath); exit != shimNotStarted {
		t.Fatalf("exit %d, want not started (init refused)", exit)
	}
	var made []string
	for _, args := range asked {
		if slices.Contains(args, "init") {
			made = args
		}
		if slices.Contains(args, "remote") && slices.Contains(args, "--project") {
			t.Fatalf("the remotes were asked for in a project: %q", args)
		}
	}
	if len(made) < 3 || made[0] != "--project" || made[1] != "kairo" || made[2] != "init" {
		t.Fatalf("the instance was made with %q, want it in project kairo (calls %q)", made, asked)
	}
	incusproject.Name = "kairo"
	spec.Project = ""
	body, _ = json.Marshal(spec)
	if err := os.WriteFile(specPath, body, 0o600); err != nil {
		t.Fatal(err)
	}
	asked = nil
	ociRun(specPath)
	for _, args := range asked {
		if slices.Contains(args, "--project") {
			t.Fatalf("a spec that names no project ran %q in one", args)
		}
	}
}
