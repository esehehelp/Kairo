package devicecontrol

import (
	"os"
	"path/filepath"
	"syscall"

	"github.com/ebitengine/purego"
)

func openNVML() (nvmlSymbols, error) {
	var dll *syscall.DLL
	var err error
	for _, p := range []string{"nvml.dll", filepath.Join(os.Getenv("ProgramFiles"), "NVIDIA Corporation", "NVSMI", "nvml.dll")} {
		if dll, err = syscall.LoadDLL(p); err == nil {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	return func(name string) (uintptr, error) {
		proc, err := dll.FindProc(name)
		if err != nil {
			return 0, err
		}
		return proc.Addr(), nil
	}, nil
}

func registerNVML(fptr any, addr uintptr) { purego.RegisterFunc(fptr, addr) }
