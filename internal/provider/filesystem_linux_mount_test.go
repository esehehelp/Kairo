//go:build linux

package provider

import (
	"context"
	"testing"
)

// Only a mount point is reported: a directory that is none (a disk
// unmounted from it) would report the filesystem above it as its own; it is
// left out, and the rest are reported all the same.
func TestOnlyMountPointsAreReported(t *testing.T) {
	p := &Filesystem{ProviderID: "fs", NodeID: "n", Filesystems: []string{"/", t.TempDir(), "/no/such/dir"}}
	snap, err := p.Observe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Resources) != 1 || snap.Resources[0].StableIdentity != "/" {
		t.Fatalf("reported %+v", snap.Resources)
	}
	if got := unescapeMount(`/mnt/a\040b`); got != "/mnt/a b" {
		t.Fatalf("unescaped %q", got)
	}
}
