//go:build linux && nvml

package devicecontrol

import "github.com/ebitengine/purego"

func openNVML() (nvmlSymbols, error) {
	h, err := purego.Dlopen("libnvidia-ml.so.1", purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		return nil, err
	}
	return func(name string) (uintptr, error) { return purego.Dlsym(h, name) }, nil
}

func registerNVML(fptr any, addr uintptr) { purego.RegisterFunc(fptr, addr) }
