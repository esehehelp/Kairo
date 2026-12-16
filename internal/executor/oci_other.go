//go:build !linux

package executor

import (
	"os"

	"kairo/internal/config"
)

func runtimeNamed(kind string) (ociRuntime, bool) {
	if kind == config.KindWSLC {
		return wslcRuntime{}, true
	}
	return nil, false
}

var runtimePresent = func(kind string) bool {
	if kind != config.KindWSLC {
		return false
	}
	_, err := os.Stat(wslcExe())
	return err == nil
}
