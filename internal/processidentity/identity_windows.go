package processidentity

import (
	"errors"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

func ForPID(pid int) (string, error) {
	handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return "", err
	}
	defer windows.CloseHandle(handle)
	var created, exited, kernel, user windows.Filetime
	if err = windows.GetProcessTimes(handle, &created, &exited, &kernel, &user); err != nil {
		return "", err
	}
	return WindowsIdentityFromFiletime(pid, uint64(created.HighDateTime)<<32|uint64(created.LowDateTime)), nil
}

func ExecutablePath(pid int) (string, error) {
	handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return "", err
	}
	defer windows.CloseHandle(handle)
	for _, size := range []int{1024, windows.MAX_LONG_PATH} {
		buf := make([]uint16, size)
		n := uint32(len(buf))
		err = windows.QueryFullProcessImageName(handle, 0, &buf[0], &n)
		if err == nil {
			return windows.UTF16ToString(buf[:n]), nil
		}
		if !errors.Is(err, windows.ERROR_INSUFFICIENT_BUFFER) {
			return "", err
		}
	}
	return "", err
}

func LineageOf(pid int, identity string) Lineage {
	return lineage(pid, identity, readProcess, nil)
}

func readProcess(pid int) (process, error) {
	handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return process{}, err
	}
	defer windows.CloseHandle(handle)
	var created, exited, kernel, user windows.Filetime
	if err = windows.GetProcessTimes(handle, &created, &exited, &kernel, &user); err != nil {
		return process{}, err
	}
	var info windows.PROCESS_BASIC_INFORMATION
	if err = windows.NtQueryInformationProcess(handle, windows.ProcessBasicInformation, unsafe.Pointer(&info), uint32(unsafe.Sizeof(info)), nil); err != nil {
		return process{}, err
	}
	var code uint32
	if err = windows.GetExitCodeProcess(handle, &code); err != nil {
		return process{}, err
	}
	start := uint64(created.HighDateTime)<<32 | uint64(created.LowDateTime)
	return process{identity: WindowsIdentityFromFiletime(pid, start), parent: int(info.InheritedFromUniqueProcessId), start: start, exited: code != 259}, nil
}

func CommandLine(pid int) (string, error) {
	handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return "", err
	}
	defer windows.CloseHandle(handle)
	const processCommandLineInformation = 60
	size := uint32(1024)
	for range 3 {
		buf := make([]byte, size)
		var need uint32
		err = windows.NtQueryInformationProcess(handle, processCommandLineInformation, unsafe.Pointer(&buf[0]), size, &need)
		if err == nil {
			s := (*windows.NTUnicodeString)(unsafe.Pointer(&buf[0]))
			if s.Buffer == nil || s.Length == 0 {
				return "", nil
			}
			return windows.UTF16ToString(unsafe.Slice(s.Buffer, s.Length/2)), nil
		}
		if need <= size {
			return "", err
		}
		size = need
	}
	return "", err
}

func startedAt(p process) time.Time {
	if p.start <= filetimeUnixEpoch {
		return time.Time{}
	}
	return time.Unix(0, int64(p.start-filetimeUnixEpoch)*100)
}

func HostProcessLiveness(pid int, expected string) (Liveness, error) {
	handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		if errors.Is(err, windows.ERROR_INVALID_PARAMETER) || errors.Is(err, windows.ERROR_NOT_FOUND) {
			return LivenessAbsent, nil
		}
		return LivenessUnknown, err
	}
	defer windows.CloseHandle(handle)
	var created, exited, kernel, user windows.Filetime
	if err = windows.GetProcessTimes(handle, &created, &exited, &kernel, &user); err != nil {
		return LivenessUnknown, err
	}
	if WindowsIdentityFromFiletime(pid, uint64(created.HighDateTime)<<32|uint64(created.LowDateTime)) != expected {
		return LivenessAbsent, nil
	}
	var code uint32
	if err = windows.GetExitCodeProcess(handle, &code); err != nil {
		return LivenessUnknown, err
	}
	if code != 259 {
		return LivenessAbsent, nil
	}
	return LivenessAlive, nil
}
