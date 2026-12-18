package devicecontrol

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	nvmlSuccess             = 0
	nvmlUninitialized       = 1
	nvmlNotSupported        = 3
	nvmlDriverNotLoaded     = 9
	nvmlGPUIsLost           = 15
	nvmlUnknownError        = 999
	nvmlTemperatureGPU      = 0
	nvmlThresholdSlowdown   = 1
	nvmlFunctionNotFoundErr = 13
)

type nvmlLib struct {
	mu           sync.Mutex
	reinitAt     time.Time
	init         func() int32
	shutdown     func() int32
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
			"nvmlInit_v2": &lib.init, "nvmlShutdown": &lib.shutdown, "nvmlDeviceGetHandleByUUID": &lib.handleByUUID, "nvmlDeviceGetNumFans": &lib.numFans,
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

type nvmlError struct {
	what string
	code int32
	text string
}

func (e *nvmlError) Error() string { return e.what + ": " + e.text }

func (l *nvmlLib) check(what string, r int32) error {
	switch r {
	case nvmlSuccess:
		return nil
	case nvmlNotSupported:
		return fmt.Errorf("%s: %w", what, errNVMLNotSupported)
	}
	return &nvmlError{what: what, code: r, text: l.errorString(r)}
}

func nvmlLost(err error) bool {
	var e *nvmlError
	if !errors.As(err, &e) {
		return false
	}
	switch e.code {
	case nvmlUninitialized, nvmlDriverNotLoaded, nvmlGPUIsLost, nvmlUnknownError:
		return true
	}
	return false
}

var nvmlReinitEvery = time.Minute

var errNVMLRecent = errors.New("NVML was started again less than a minute ago")

func (l *nvmlLib) reinit() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.reinitAt.IsZero() && time.Since(l.reinitAt) < nvmlReinitEvery {
		return errNVMLRecent
	}
	l.reinitAt = time.Now()
	if l.shutdown != nil {
		l.shutdown()
	}
	if r := l.init(); r != nvmlSuccess {
		return fmt.Errorf("nvmlInit again: %s", l.errorString(r))
	}
	return nil
}

func (l *nvmlLib) do(uuid string, call func(h uintptr) error) error {
	run := func() error {
		h, err := l.device(uuid)
		if err != nil {
			return err
		}
		return call(h)
	}
	err := run()
	if !nvmlLost(err) {
		return err
	}
	if rerr := l.reinit(); rerr != nil {
		return errors.Join(err, rerr)
	}
	return run()
}

func (l *nvmlLib) device(uuid string) (uintptr, error) {
	var h uintptr
	return h, l.check("nvmlDeviceGetHandleByUUID "+uuid, l.handleByUUID(uuid, &h))
}
