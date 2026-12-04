//go:build !linux

package executor

import "kairo/internal/config"

func runtimeNamed(kind string) (ociRuntime, bool) {
	if kind == config.KindWSLC {
		return wslcRuntime{}, true
	}
	return nil, false
}
