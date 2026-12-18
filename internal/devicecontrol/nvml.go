package devicecontrol

import (
	"errors"
	"fmt"
	"slices"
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
	resets       uint64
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

type nvmlLoader struct {
	mu    sync.Mutex
	open  func() (*nvmlLib, error)
	lib   *nvmlLib
	ready bool
	final bool
	err   error
	tried time.Time
}

var nvmlDefault = &nvmlLoader{open: openNVMLLib}

func loadedNVML() (*nvmlLib, error) { return nvmlDefault.load() }

func (n *nvmlLoader) load() (*nvmlLib, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.ready:
		return n.lib, nil
	case n.final, !n.tried.IsZero() && time.Since(n.tried) < nvmlReinitEvery:
		return nil, n.err
	}
	n.tried = time.Now()
	if n.lib == nil {
		lib, err := n.open()
		if err != nil {
			n.err, n.final = err, errors.Is(err, errNVMLLacks)
			return nil, err
		}
		n.lib = lib
	}
	if r := n.lib.init(); r != nvmlSuccess {
		n.err = fmt.Errorf("nvmlInit: %s", n.lib.errorString(r))
		return nil, n.err
	}
	n.ready = true
	return n.lib, nil
}

var errNVMLLacks = errors.New("NVML lacks what the controller needs")

func openNVMLLib() (*nvmlLib, error) {
	sym, err := openNVML()
	if err != nil {
		return nil, fmt.Errorf("NVML not loaded: %w", err)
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
		return nil, fmt.Errorf("%w: %v", errNVMLLacks, missing)
	}
	return lib, nil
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
	switch e := err.(type) {
	case *nvmlError:
		switch e.code {
		case nvmlUninitialized, nvmlDriverNotLoaded, nvmlGPUIsLost, nvmlUnknownError:
			return true
		}
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(e.Unwrap(), nvmlLost)
	case interface{ Unwrap() error }:
		return nvmlLost(e.Unwrap())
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
	l.resets++
	return nil
}

func (l *nvmlLib) restarts() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.resets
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
