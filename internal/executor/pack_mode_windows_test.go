package executor

import (
	"archive/tar"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sys/windows"
)

func setLXMode(t *testing.T, p string, mode uint32) {
	t.Helper()
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	buf := alignedBytes(8 + len(lxModEA) + 1 + 4)
	buf[5] = byte(len(lxModEA))
	binary.LittleEndian.PutUint16(buf[6:8], 4)
	copy(buf[8:], lxModEA)
	binary.LittleEndian.PutUint32(buf[8+len(lxModEA)+1:], mode)
	var iosb windows.IO_STATUS_BLOCK
	if err := windows.NtSetEaFile(windows.Handle(f.Fd()), &iosb, &buf[0], uint32(len(buf))); err != nil {
		t.Fatalf("set %s on %s: %v", lxModEA, p, err)
	}
}

func packedModes(t *testing.T, packPath string) map[string]int64 {
	t.Helper()
	f, err := os.Open(packPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := zstd.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	out := map[string]int64{}
	tr := tar.NewReader(zr)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			out[h.Name] = h.Mode
		}
	}
}

func TestAFilePackedOnWindowsCarriesTheModeItHadInLinux(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	root, data := filepath.Join(base, "volatile"), filepath.Join(base, "data")
	for _, d := range []string{root, filepath.Join(data, "bin")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	elf := []byte("\x7fELF\x02\x01\x01")
	for name, body := range map[string][]byte{
		"bin/tool": elf, "run.sh": []byte("#!/bin/sh\necho hi\n"), "data.txt": []byte("rows\n"),
		"bin/lib.so": elf, "bin/private": []byte("plain, but executable in Linux\n"),
	} {
		if err := os.WriteFile(filepath.Join(data, filepath.FromSlash(name)), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	setLXMode(t, filepath.Join(data, "bin", "lib.so"), lxRegularFile|0o644)
	setLXMode(t, filepath.Join(data, "bin", "private"), lxRegularFile|0o750)
	res, err := (localStoreFS{}).PackDir(ctx, root, data, "obj_m")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{"bin/tool": 0o755, "run.sh": 0o755, "data.txt": 0o666, "bin/lib.so": 0o644, "bin/private": 0o750}
	got := packedModes(t, res.packPath)
	for name, mode := range want {
		if got[name] != mode {
			t.Errorf("%s packed as %o, want %o", name, got[name], mode)
		}
	}
}
