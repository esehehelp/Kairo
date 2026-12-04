package executor

import "kairo/internal/config"

func runtimeNamed(kind string) (ociRuntime, bool) {
	if kind == config.KindIncus {
		return incusRuntime{}, true
	}
	return nil, false
}
