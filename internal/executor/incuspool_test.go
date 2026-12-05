package executor

import (
	"errors"
	"strings"
	"testing"
)

func TestAnImageThatDoesNotFitItsPoolsVolumeSizeSaysSo(t *testing.T) {
	err := poolTooSmall(errors.New("incus init: exit status 1: Error: Failed creating instance from image: Unable to unpack image, run out of disk space (consider increasing your pool's volume.size)"))
	if !strings.Contains(err.Error(), "too small for it") || !strings.Contains(err.Error(), "run out of disk space") {
		t.Fatalf("%v", err)
	}
	other := errors.New("incus init: exit status 1: Error: image not found")
	if got := poolTooSmall(other); got != other {
		t.Fatalf("%v", got)
	}
}
