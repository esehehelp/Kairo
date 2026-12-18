package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTheControllerLogIsAppendedAndMovedAsideOnceItGrowsPastItsLimit(t *testing.T) {
	saved := controllerLogRotate
	controllerLogRotate = 16
	defer func() { controllerLogRotate = saved }()
	path := filepath.Join(t.TempDir(), "controller.log")
	write := func(line string) {
		t.Helper()
		f, err := openControllerLog(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(line); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	write("first\n")
	write("second\n")
	write("third, past it\n")
	if body, err := os.ReadFile(path); err != nil || string(body) != "first\nsecond\nthird, past it\n" {
		t.Fatalf("appended log %q %v", body, err)
	}
	write("fourth\n")
	if body, err := os.ReadFile(path); err != nil || string(body) != "fourth\n" {
		t.Fatalf("the log after it passed its limit %q %v", body, err)
	}
	if body, err := os.ReadFile(path + ".1"); err != nil || string(body) != "first\nsecond\nthird, past it\n" {
		t.Fatalf("the log moved aside %q %v", body, err)
	}
}
