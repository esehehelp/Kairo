package provider

import (
	"context"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

type memoryStatusEx struct {
	Length, MemoryLoad                                                                                   uint32
	TotalPhys, AvailPhys, TotalPageFile, AvailPageFile, TotalVirtual, AvailVirtual, AvailExtendedVirtual uint64
}

var (
	procGlobalMemoryStatusEx = windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")
	procGetSystemTimes       = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetSystemTimes")
)

func (p *Host) Observe(context.Context) (Snapshot, error) {
	m := memoryStatusEx{}
	m.Length = uint32(unsafe.Sizeof(m))
	if ok, _, err := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&m))); ok == 0 {
		return Snapshot{}, err
	}
	guestTotal := p.guestTotal()
	if held := p.guest(); held != nil {
		if session, used, ok := held(); ok && session != "" {
			if resident, found := vmResident("vmmem" + session); found {
				return boundByGuest(p.snapshotWithGuest(int64(m.TotalPhys), int64(m.AvailPhys), resident, used), guestTotal, used), nil
			}
			return boundByGuest(p.snapshot(int64(m.TotalPhys), int64(m.AvailPhys)), guestTotal, used), nil
		}
	}
	return boundByGuest(p.snapshot(int64(m.TotalPhys), int64(m.AvailPhys)), guestTotal, -1), nil
}

func SessionVMRAM(session string) (int64, int64, int64, bool) {
	m := memoryStatusEx{}
	m.Length = uint32(unsafe.Sizeof(m))
	if ok, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&m))); ok == 0 {
		return 0, 0, 0, false
	}
	resident, found := vmResident("vmmem" + session)
	return int64(m.TotalPhys), int64(m.AvailPhys), resident, found
}

func vmResident(name string) (int64, bool) {
	var resident, newest int64
	found := false
	eachSystemProcess(func(p *windows.SYSTEM_PROCESS_INFORMATION) {
		if strings.EqualFold(p.ImageName.String(), name) && (!found || p.CreateTime > newest) {
			resident, newest, found = int64(p.WorkingSetSize), p.CreateTime, true
		}
	})
	return resident, found
}

func filetimeSeconds(f windows.Filetime) float64 {
	return float64(uint64(f.HighDateTime)<<32|uint64(f.LowDateTime)) / 1e7
}

func readCPUTimes() (cpuTimes, error) {
	var t cpuTimes
	var idle, kernel, user windows.Filetime
	if ok, _, err := procGetSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user))); ok == 0 {
		return t, err
	}
	t.total, t.idle = filetimeSeconds(kernel)+filetimeSeconds(user), filetimeSeconds(idle)
	known := eachSystemProcess(func(p *windows.SYSTEM_PROCESS_INFORMATION) {
		if name := strings.ToLower(p.ImageName.String()); strings.HasPrefix(name, "vmmemwslc") {
			t.kairo += float64(p.UserTime+p.KernelTime) / 1e7
		}
	})
	if !known {
		return t, nil
	}
	t.kairoKnown = true
	return t, nil
}

func eachSystemProcess(fn func(*windows.SYSTEM_PROCESS_INFORMATION)) bool {
	size := uint32(1 << 20)
	var buf []byte
	for range 8 {
		buf = make([]byte, size)
		var needed uint32
		err := windows.NtQuerySystemInformation(windows.SystemProcessInformation, unsafe.Pointer(&buf[0]), size, &needed)
		if err == nil {
			break
		}
		if err != windows.STATUS_INFO_LENGTH_MISMATCH {
			return false
		}
		size = max(size*2, needed+64<<10)
		buf = nil
	}
	if buf == nil {
		return false
	}
	for offset := uint32(0); ; {
		p := (*windows.SYSTEM_PROCESS_INFORMATION)(unsafe.Pointer(&buf[offset]))
		fn(p)
		if p.NextEntryOffset == 0 {
			break
		}
		offset += p.NextEntryOffset
		if int(offset) >= len(buf) {
			break
		}
	}
	return true
}
