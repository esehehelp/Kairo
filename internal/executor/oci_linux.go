package executor

import (
	"os/exec"

	"kairo/internal/config"
)

func runtimeNamed(kind string) (ociRuntime, bool) {
	if kind == config.KindIncus {
		return incusRuntime{}, true
	}
	return nil, false
}

var runtimePresent = func(kind string) bool {
	if kind != config.KindIncus {
		return false
	}
	_, err := exec.LookPath("incus")
	return err == nil
}
