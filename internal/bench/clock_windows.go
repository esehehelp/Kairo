package bench

import (
	"syscall"
	"unsafe"
)

var (
	procQueryPerformanceCounter   = kernel32.NewProc("QueryPerformanceCounter")
	procQueryPerformanceFrequency = kernel32.NewProc("QueryPerformanceFrequency")
	qpcFrequency                  = func() int64 {
		var f int64
		procQueryPerformanceFrequency.Call(uintptr(unsafe.Pointer(&f)))
		return f
	}()
)

func monoNow() int64 {
	var c int64
	syscall.SyscallN(procQueryPerformanceCounter.Addr(), uintptr(unsafe.Pointer(&c)))
	return c/qpcFrequency*1e9 + c%qpcFrequency*1e9/qpcFrequency
}
