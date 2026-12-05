//go:build !windows && !(linux && nvml)

package devicecontrol

import "errors"

func openNVML() (nvmlSymbols, error) {
	return nil, errors.New("built without NVML (the controller's own build, kairo-controller, made with -tags nvml, has it)")
}

func registerNVML(any, uintptr) {}
