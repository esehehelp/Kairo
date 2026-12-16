package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSecretFilesAreReadAsTheFilesFoundAndNoLink(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "set", "nodes"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"set/key": "k", "set/nodes/a.key": "a", "other": "o"} {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	linked := os.Symlink(filepath.Join(dir, "other"), filepath.Join(dir, "set", "link")) == nil
	files, err := secretFiles([]string{filepath.Join(dir, "set"), filepath.Join(dir, "other")})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 3 || string(files["key"]) != "k" || string(files["nodes/a.key"]) != "a" || string(files["other"]) != "o" {
		t.Fatalf("files %v", files)
	}
	if linked {
		if _, err := secretFiles([]string{filepath.Join(dir, "set", "link")}); err == nil {
			t.Fatal("a link given as a file read")
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	found, err := root.Lstat("other")
	if err != nil {
		t.Fatal(err)
	}
	if body, err := readLstatted(root, "other", "other", found); err != nil || string(body) != "o" {
		t.Fatalf("the file found: %q %v", body, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "swapped"), []byte("s"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readLstatted(root, "swapped", "swapped", found); err == nil {
		t.Fatal("a file other than the one found read")
	}
	if linked {
		if _, err := readLstatted(root, filepath.Join("set", "link"), "link", found); err == nil {
			t.Fatal("a link put where the file found was read through")
		}
	}
}

func TestASecretDirectorySwappedWhileItIsReadIsRefused(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	foundA, err := os.Lstat(a)
	if err != nil {
		t.Fatal(err)
	}
	root, err := openFoundDir(a, foundA)
	if err != nil {
		t.Fatal(err)
	}
	root.Close()
	foundB, err := os.Lstat(b)
	if err != nil {
		t.Fatal(err)
	}
	if root, err := openFoundDir(a, foundB); err == nil {
		root.Close()
		t.Fatal("a directory other than the one found opened")
	}
}
