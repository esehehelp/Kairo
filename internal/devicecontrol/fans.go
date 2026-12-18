package devicecontrol

import (
	"errors"
	"fmt"
)

type gpuFans interface {
	Fans(uuid string) (count, low, high int, err error)
	Set(uuid string, pct int) error
	Reset(uuid string) error
	Heat(uuid string) (temp, slowdown int, err error)
	Targets(uuid string) (pcts []int, err error)
	Resets() uint64
}

type noFans struct{}

var errNoFans = errors.New("this controller does not reach the GPU's fans")

func (noFans) Fans(string) (int, int, int, error) { return 0, 0, 0, errNoFans }
func (noFans) Set(string, int) error              { return errNoFans }
func (noFans) Reset(string) error                 { return errNoFans }
func (noFans) Heat(string) (int, int, error)      { return 0, 0, errNoFans }
func (noFans) Targets(string) ([]int, error)      { return nil, errNoFans }
func (noFans) Resets() uint64                     { return 0 }

type nvmlFans struct{ nvml *nvmlLib }

func (f nvmlFans) load() (*nvmlLib, error) {
	if f.nvml != nil {
		return f.nvml, nil
	}
	return loadedNVML()
}

func (f nvmlFans) Fans(uuid string) (int, int, int, error) {
	lib, err := f.load()
	if err != nil {
		return 0, 0, 0, err
	}
	if lib.numFans == nil || lib.setFan == nil || lib.setDefault == nil {
		return 0, 0, 0, errors.New("the NVML of this driver cannot set a fan (nvmlDeviceSetFanSpeed_v2)")
	}
	var n, low, high uint32
	err = lib.do(uuid, func(h uintptr) error {
		if err := lib.check("nvmlDeviceGetNumFans", lib.numFans(h, &n)); err != nil {
			return err
		}
		low, high = 0, 100
		if lib.minMaxFan == nil {
			return nil
		}
		return lib.check("nvmlDeviceGetMinMaxFanSpeed", lib.minMaxFan(h, &low, &high))
	})
	if err != nil {
		return 0, 0, 0, err
	}
	if n == 0 {
		return 0, 0, 0, errors.New("the GPU has no fan of its own")
	}
	return int(n), int(low), int(high), nil
}

func (f nvmlFans) each(uuid string, do func(lib *nvmlLib, h uintptr, fan uint32) error) error {
	lib, err := f.load()
	if err != nil {
		return err
	}
	return lib.do(uuid, func(h uintptr) error {
		var n uint32
		if err := lib.check("nvmlDeviceGetNumFans", lib.numFans(h, &n)); err != nil {
			return err
		}
		var errs []error
		for fan := uint32(0); fan < n; fan++ {
			errs = append(errs, do(lib, h, fan))
		}
		return errors.Join(errs...)
	})
}

func (f nvmlFans) Set(uuid string, pct int) error {
	return f.each(uuid, func(lib *nvmlLib, h uintptr, fan uint32) error {
		if err := lib.check(fmt.Sprintf("nvmlDeviceSetFanSpeed_v2 fan %d", fan), lib.setFan(h, fan, uint32(pct))); err != nil {
			return err
		}
		if lib.targetFan == nil {
			return nil
		}
		var got uint32
		if err := lib.check("nvmlDeviceGetTargetFanSpeed", lib.targetFan(h, fan, &got)); err != nil {
			return err
		}
		if int(got) != pct {
			return fmt.Errorf("fan %d is aimed at %d%%, not %d%%", fan, got, pct)
		}
		return nil
	})
}

func (f nvmlFans) Reset(uuid string) error {
	return f.each(uuid, func(lib *nvmlLib, h uintptr, fan uint32) error {
		return lib.check(fmt.Sprintf("nvmlDeviceSetDefaultFanSpeed_v2 fan %d", fan), lib.setDefault(h, fan))
	})
}

func (f nvmlFans) Heat(uuid string) (int, int, error) {
	lib, err := f.load()
	if err != nil {
		return 0, 0, err
	}
	if lib.temperature == nil {
		return 0, 0, errors.New("NVML cannot read the GPU's temperature")
	}
	var temp, slowdown uint32
	err = lib.do(uuid, func(h uintptr) error {
		if err := lib.check("nvmlDeviceGetTemperature", lib.temperature(h, nvmlTemperatureGPU, &temp)); err != nil {
			return err
		}
		if lib.threshold == nil || lib.threshold(h, nvmlThresholdSlowdown, &slowdown) != nvmlSuccess || slowdown == 0 {
			slowdown = defaultSlowdownC
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return int(temp), int(slowdown), nil
}

const (
	defaultSlowdownC = 90
	fanGuardMargin   = 5
	fanGuardRelease  = 15
)

func (f nvmlFans) Targets(uuid string) ([]int, error) {
	lib, err := f.load()
	if err != nil {
		return nil, err
	}
	if lib.targetFan == nil {
		return nil, errors.New("NVML cannot read where the GPU's fans are aimed")
	}
	var got []int
	err = f.each(uuid, func(lib *nvmlLib, h uintptr, fan uint32) error {
		if fan == 0 {
			got = got[:0]
		}
		var pct uint32
		if err := lib.check(fmt.Sprintf("nvmlDeviceGetTargetFanSpeed fan %d", fan), lib.targetFan(h, fan, &pct)); err != nil {
			return err
		}
		got = append(got, int(pct))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return got, nil
}

func (f nvmlFans) Resets() uint64 {
	lib, err := f.load()
	if err != nil {
		return 0
	}
	return lib.restarts()
}
