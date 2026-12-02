package executor

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSecretsAreMountedReadOnlyByName(t *testing.T) {
	held := map[string]string{"kinf-router": "/etc/kairo/secrets/kinf-router", "other": "/srv/other"}
	mounts, err := secretMounts(held, json.RawMessage(`{"container":true,"secrets":["kinf-router"]}`), "n1")
	if err != nil {
		t.Fatal(err)
	}
	if len(mounts) != 1 || mounts[0] != (containerMount{Source: "/etc/kairo/secrets/kinf-router", Path: "/kairo/secrets/kinf-router", ReadOnly: true, Secret: true}) {
		t.Fatalf("mounts %+v", mounts)
	}
	if _, err := secretMounts(held, json.RawMessage(`{"secrets":["missing"]}`), "n1"); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("a secret this node lacks: %v", err)
	}
	if m, err := secretMounts(nil, json.RawMessage(`{"container":true}`), "n1"); err != nil || len(m) != 0 {
		t.Fatalf("none asked: %v %v", m, err)
	}
}
