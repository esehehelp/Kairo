package executor

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestAnIncusPoolsVolumeSizeIsRaisedToTheConfiguredSizeOnly(t *testing.T) {
	for _, c := range []struct {
		current string
		set     string
	}{
		{"", "40GiB"},
		{"10GiB", "40GiB"},
		{"40GiB", ""},
		{"100GiB", ""},
		{"50GB", ""},
	} {
		var set []string
		incus := func(_ context.Context, args ...string) ([]byte, error) {
			switch strings.Join(args[:2], " ") {
			case "profile device":
				return []byte("default\n"), nil
			case "storage get":
				if args[2] != "default" || args[3] != "volume.size" {
					t.Fatalf("got %q", args)
				}
				return []byte(c.current + "\n"), nil
			case "storage set":
				set = append(set, args[2]+" "+args[3]+" "+args[4])
				return nil, nil
			}
			t.Fatalf("ran %q", args)
			return nil, nil
		}
		if err := setPoolVolumeSize(context.Background(), 40, incus); err != nil {
			t.Fatal(err)
		}
		want := []string(nil)
		if c.set != "" {
			want = []string{"default volume.size " + c.set}
		}
		if strings.Join(set, ",") != strings.Join(want, ",") {
			t.Errorf("volume.size %q: set %q, want %q", c.current, set, want)
		}
	}
	failing := func(context.Context, ...string) ([]byte, error) { return nil, errors.New("incus: not found") }
	if err := setPoolVolumeSize(context.Background(), 40, failing); err == nil {
		t.Fatal("a failing incus taken as set")
	}
}

func TestAnImageThatDoesNotFitItsPoolsVolumeSizeSaysSo(t *testing.T) {
	err := poolTooSmall(errors.New("incus init: exit status 1: Error: Failed creating instance from image: Unable to unpack image, run out of disk space (consider increasing your pool's volume.size)"))
	if !strings.Contains(err.Error(), "volume_size_gib") || !strings.Contains(err.Error(), "run out of disk space") {
		t.Fatalf("%v", err)
	}
	other := errors.New("incus init: exit status 1: Error: image not found")
	if got := poolTooSmall(other); got != other {
		t.Fatalf("%v", got)
	}
}
