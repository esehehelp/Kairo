package provider

import (
	"encoding/binary"
	"testing"
)

// An NVMe health log gives the composite temperature (kelvin) and the
// counters; identify data gives the model and the disk's own thresholds;
// the hottest disk's temperature is the filesystem's.
func TestNVMeHealthIsRead(t *testing.T) {
	log := make([]byte, 512)
	binary.LittleEndian.PutUint16(log[1:], 273+71) // 71 C (kelvin, as integers)
	log[0] = 0x2
	binary.LittleEndian.PutUint64(log[144:], 21)
	binary.LittleEndian.PutUint64(log[160:], 3)
	binary.LittleEndian.PutUint32(log[192:], 5)
	binary.LittleEndian.PutUint32(log[196:], 1)
	binary.LittleEndian.PutUint32(log[216:], 2)
	binary.LittleEndian.PutUint32(log[220:], 1)
	d := nvmeHealth("PhysicalDrive2", log)
	if d.TemperatureC == nil || *d.TemperatureC < 70.8 || *d.TemperatureC > 70.9 {
		t.Fatalf("temperature %v", d.TemperatureC)
	}
	if *d.CriticalWarning != 2 || *d.UnsafeShutdowns != 21 || *d.MediaErrors != 3 || *d.WarningTempMinutes != 5 || *d.CriticalTempMinutes != 1 || *d.ThrottleCount != 3 {
		t.Fatalf("counters %+v", d)
	}
	id := make([]byte, 4096)
	copy(id[24:64], "XF-2TB 2280                             ")
	binary.LittleEndian.PutUint16(id[266:], 373)
	binary.LittleEndian.PutUint16(id[268:], 383)
	d.identify(id)
	if d.Model != "XF-2TB 2280" || *d.WarningC < 99.8 || *d.CriticalC < 109.8 {
		t.Fatalf("identify %q %v %v", d.Model, *d.WarningC, *d.CriticalC)
	}
	if hot := hottest([]DiskHealth{{Disk: "a"}, d, {Disk: "b", TemperatureC: ptr(40.0)}}); hot == nil || *hot != *d.TemperatureC {
		t.Fatalf("hottest %v", hot)
	}
	if hottest([]DiskHealth{{Disk: "usb"}}) != nil {
		t.Fatal("a temperature from a disk that gives none")
	}
	if short := nvmeHealth("x", make([]byte, 10)); short.TemperatureC != nil {
		t.Fatal("a temperature from a short log")
	}
}

func ptr(v float64) *float64 { return &v }
