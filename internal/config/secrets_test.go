package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAgentSecretsAreDirectoriesByName(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "key")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n[[executors]]\nid = \"host-a-linux\"\nkind = \"" + testKind + "\"\n"
	quoted := filepath.ToSlash
	a, err := LoadAgent(writeConfig(t, base+"[secrets]\nzeta = \""+quoted(dir)+"\"\nalpha = \""+quoted(dir)+"\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if a.SecretNames() != "alpha,zeta" {
		t.Fatalf("names %q", a.SecretNames())
	}
	for _, c := range []struct{ body, want string }{
		{"[secrets]\nBad = \"" + quoted(dir) + "\"\n", "name"},
		{"[secrets]\nk = \"relative/dir\"\n", "absolute"},
		{"[secrets]\nk = \"" + quoted(file) + "\"\n", "no directory"},
		{"[secrets]\nk = \"" + quoted(filepath.Join(dir, "gone")) + "\"\n", "secrets.k"},
	} {
		if _, err := LoadAgent(writeConfig(t, base+c.body)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: %v, want %q", c.body, err, c.want)
		}
	}
	if _, err := (Executor{ID: "e", Kind: testKind, Labels: map[string]string{"secrets": "x"}}).Attributes(); err == nil {
		t.Fatal("an executor declared the secrets it holds")
	}
}
