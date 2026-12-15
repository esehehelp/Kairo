package main

import (
	"archive/tar"
	"bytes"
	"testing"
)

func tarOf(t *testing.T, entries ...tar.Header) *bytes.Buffer {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, h := range entries {
		body := []byte("v-" + h.Name)
		if h.Typeflag == tar.TypeReg {
			h.Size = int64(len(body))
		}
		h.Mode = 0o600
		if err := w.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			if _, err := w.Write(body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return &b
}

func TestASecretIsReadFromATarStream(t *testing.T) {
	files, err := secretTarFiles(tarOf(t, tar.Header{Name: "./", Typeflag: tar.TypeDir}, tar.Header{Name: "./key", Typeflag: tar.TypeReg}, tar.Header{Name: "ca.pem", Typeflag: tar.TypeReg}, tar.Header{Name: "./nodes/", Typeflag: tar.TypeDir}, tar.Header{Name: "./nodes/a.key", Typeflag: tar.TypeReg}))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 3 || string(files["key"]) != "v-./key" || string(files["ca.pem"]) != "v-ca.pem" || string(files["nodes/a.key"]) != "v-./nodes/a.key" {
		t.Fatalf("files %q", files)
	}
	for _, bad := range []*bytes.Buffer{
		tarOf(t, tar.Header{Name: "../key", Typeflag: tar.TypeReg}),
		tarOf(t, tar.Header{Name: "/etc/key", Typeflag: tar.TypeReg}),
		tarOf(t, tar.Header{Name: "./sub/", Typeflag: tar.TypeDir}),
		tarOf(t, tar.Header{Name: "./link", Typeflag: tar.TypeSymlink, Linkname: "/etc/shadow"}),
		tarOf(t, tar.Header{Name: "./", Typeflag: tar.TypeDir}),
		bytes.NewBufferString("not a tar stream at all, long enough to be read as a header block............................................................................................................................................................................................................................................................................................................................................................................................................................................................................"),
	} {
		if files, err := secretTarFiles(bad); err == nil {
			t.Fatalf("accepted %q", files)
		}
	}
}
