package main

import (
	"testing"

	"kairo/internal/machine"
)

func TestFATAndExFATCannotKeepOwners(t *testing.T) {
	for fs, want := range map[string]bool{"NTFS": true, "ReFS": true, "exFAT": false, "FAT32": false, "fat": false} {
		if keepsOwners(fs) != want {
			t.Errorf("%s: keeps owners %v", fs, !want)
		}
	}
	got := machine.UnownedFilesystems(map[string]string{machine.UnownedFilesystemsAttribute: "e:, F:,"})
	if len(got) != 2 || !got["E:"] || !got["F:"] {
		t.Fatalf("unowned %v", got)
	}
}
