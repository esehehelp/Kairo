//go:build !linux && !windows

package devicecontrol

import "errors"

func openNVML() (nvmlSymbols, error) {
	return nil, errors.New("NVML is read on Linux and Windows only")
}

func registerNVML(any, uintptr) {}
