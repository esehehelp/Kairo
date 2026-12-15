package executor

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestDeliveredSecretsAreWrittenOnlyToATmpfsAndRemoved(t *testing.T) {
	root, onTmpfs := secretsRoot, secretsOnTmpfs
	t.Cleanup(func() { secretsRoot, secretsOnTmpfs = root, onTmpfs })
	secretsRoot = filepath.Join(t.TempDir(), "secrets")
	secretsOnTmpfs = func(string) error { return errors.New("a disk") }
	selector := json.RawMessage(`{"container":true,"delivered_secrets":["kinf-router"]}`)
	delivered := map[string]map[string][]byte{"kinf-router": {"key": []byte("v"), "nodes/pve0.key": []byte("n")}}
	if _, err := deliverSecrets("ex1", "att_1", selector, delivered); err == nil || !strings.Contains(err.Error(), "never written to a disk") {
		t.Fatalf("written to a disk: %v", err)
	}
	secretsOnTmpfs = func(string) error { return nil }
	if m, err := deliverSecrets("ex1", "att_1", json.RawMessage(`{"container":true}`), nil); err != nil || len(m) != 0 {
		t.Fatalf("nothing to deliver: %v %v", m, err)
	}
	if _, err := deliverSecrets("ex1", "att_1", selector, nil); err == nil || !strings.Contains(err.Error(), "not delivered") {
		t.Fatalf("a missing secret: %v", err)
	}
	if _, err := deliverSecrets("ex1", "att_1", selector, map[string]map[string][]byte{"kinf-router": {"../key": []byte("v")}}); err == nil {
		t.Fatal("a file name with a path accepted")
	}
	mounts, err := deliverSecrets("ex1", "att_1", selector, delivered)
	if err != nil {
		t.Fatal(err)
	}
	if len(mounts) != 1 || mounts[0].Path != containerSecrets+"/kinf-router" || !mounts[0].ReadOnly || !mounts[0].Secret {
		t.Fatalf("mounts %+v", mounts)
	}
	body, err := os.ReadFile(filepath.Join(mounts[0].Source, "key"))
	if err != nil || string(body) != "v" {
		t.Fatalf("written %q %v", body, err)
	}
	if body, err := os.ReadFile(filepath.Join(mounts[0].Source, "nodes", "pve0.key")); err != nil || string(body) != "n" {
		t.Fatalf("nested %q %v", body, err)
	}
	if _, err := deliverSecrets("ex1", "att_3", selector, map[string]map[string][]byte{"kinf-router": {"a/../../x": []byte("v")}}); err == nil {
		t.Fatal("a path out of the secret accepted")
	}
	if runtime.GOOS == "linux" {
		if info, err := os.Stat(filepath.Join(mounts[0].Source, "key")); err != nil || info.Mode().Perm() != 0o400 {
			t.Fatalf("mode %v %v", info.Mode(), err)
		}
	}
	removeAttemptSecrets("ex1", "att_1")
	if _, err := os.Stat(filepath.Join(secretsRoot, "ex1", "att_1")); !os.IsNotExist(err) {
		t.Fatalf("left after the attempt: %v", err)
	}
	if attemptSecretsDir("ex1", "../x") != "" || attemptSecretsDir("ex1", "") != "" || attemptSecretsDir("..", "att_1") != "" {
		t.Fatal("an id outside the root")
	}
	if _, err := deliverSecrets("ex2", "att_2", selector, delivered); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "linux" {
		if info, err := os.Stat(secretsRoot); err != nil || info.Mode().Perm() != 0o700 {
			t.Fatalf("root mode %v %v", info.Mode(), err)
		}
	}
	removeAttemptSecrets("ex1", "att_2")
	if _, err := os.Stat(filepath.Join(secretsRoot, "ex2", "att_2", "kinf-router", "key")); err != nil {
		t.Fatalf("another executor's attempt lost its secret: %v", err)
	}
}
