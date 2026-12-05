package devicecontrol

import (
	"errors"
	"fmt"
	"sync"
)

const (
	nvmlSuccess             = 0
	nvmlNotSupported        = 3
	nvmlTemperatureGPU      = 0
	nvmlThresholdSlowdown   = 1
	nvmlFunctionNotFoundErr = 13
)

type nvmlLib struct {
	init         func() int32
	handleByUUID func(string, *uintptr) int32
	numFans      func(uintptr, *uint32) int32
	minMaxFan    func(uintptr, *uint32, *uint32) int32
	setFan       func(uintptr, uint32, uint32) int32
	setDefault   func(uintptr, uint32) int32
	targetFan    func(uintptr, uint32, *uint32) int32
	temperature  func(uintptr, uint32, *uint32) int32
	threshold    func(uintptr, uint32, *uint32) int32
	errorString  func(int32) string
}

type nvmlSymbols func(name string) (uintptr, error)

var (
	nvmlOnce   sync.Once
	nvmlLoaded *nvmlLib
	nvmlErr    error
)

func loadedNVML() (*nvmlLib, error) {
	nvmlOnce.Do(func() {
		sym, err := openNVML()
		if err != nil {
			nvmlErr = fmt.Errorf("NVML not loaded: %w", err)
			return
		}
		lib := &nvmlLib{}
		var missing []string
		for name, fptr := range map[string]any{
			"nvmlInit_v2": &lib.init, "nvmlDeviceGetHandleByUUID": &lib.handleByUUID, "nvmlDeviceGetNumFans": &lib.numFans,
			"nvmlDeviceGetMinMaxFanSpeed": &lib.minMaxFan, "nvmlDeviceSetFanSpeed_v2": &lib.setFan, "nvmlDeviceSetDefaultFanSpeed_v2": &lib.setDefault,
			"nvmlDeviceGetTargetFanSpeed": &lib.targetFan, "nvmlDeviceGetTemperature": &lib.temperature,
			"nvmlDeviceGetTemperatureThreshold": &lib.threshold, "nvmlErrorString": &lib.errorString,
		} {
			addr, err := sym(name)
			if err != nil || addr == 0 {
				missing = append(missing, name)
				continue
			}
			registerNVML(fptr, addr)
		}
		if lib.init == nil || lib.handleByUUID == nil || lib.errorString == nil {
			nvmlErr = fmt.Errorf("NVML lacks %v", missing)
			return
		}
		if r := lib.init(); r != nvmlSuccess {
			nvmlErr = fmt.Errorf("nvmlInit: %s", lib.errorString(r))
			return
		}
		nvmlLoaded = lib
	})
	return nvmlLoaded, nvmlErr
}

var errNVMLNotSupported = errors.New("not supported by the driver")

func (l *nvmlLib) check(what string, r int32) error {
	switch r {
	case nvmlSuccess:
		return nil
	case nvmlNotSupported:
		return fmt.Errorf("%s: %w", what, errNVMLNotSupported)
	}
	return fmt.Errorf("%s: %s", what, l.errorString(r))
}

func (l *nvmlLib) device(uuid string) (uintptr, error) {
	var h uintptr
	return h, l.check("nvmlDeviceGetHandleByUUID "+uuid, l.handleByUUID(uuid, &h))
}
