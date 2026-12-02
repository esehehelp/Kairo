//go:build linux

package provider

import (
	"context"
	"testing"
)

func TestOnlyMountPointsAreObservedAndEveryConfiguredOneIsReported(t *testing.T) {
	dir := t.TempDir()
	p := &Filesystem{ProviderID: "fs", NodeID: "n", Filesystems: []string{"/", dir, "/no/such/dir"}}
	snap, err := p.Observe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Resources) != 3 || snap.Resources[0].StableIdentity != "/" || snap.Resources[1].StableIdentity != dir || snap.Resources[2].StableIdentity != "/no/such/dir" {
		t.Fatalf("reported %+v", snap.Resources)
	}
	if len(snap.Observations) != 1 || snap.Observations[0].ResourceID != "n-disk-/" {
		t.Fatalf("observed %+v", snap.Observations)
	}
	if got := unescapeMount(`/mnt/a\040b`); got != "/mnt/a b" {
		t.Fatalf("unescaped %q", got)
	}
}
