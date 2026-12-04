//go:build windows && (amd64 || arm64)

package pdh

import (
	"fmt"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	dll                             = windows.NewLazySystemDLL("pdh.dll")
	procPdhOpenQueryW               = dll.NewProc("PdhOpenQueryW")
	procPdhAddEnglishCounterW       = dll.NewProc("PdhAddEnglishCounterW")
	procPdhCollectQueryData         = dll.NewProc("PdhCollectQueryData")
	procPdhGetFormattedCounterArray = dll.NewProc("PdhGetFormattedCounterArrayW")
	procPdhCloseQuery               = dll.NewProc("PdhCloseQuery")
)

const (
	pdhMoreData       = 0x800007D2
	pdhFmtDouble      = 0x00000200
	pdhFmtNoCap100    = 0x00008000
	pdhCStatusValid   = 0x00000000
	pdhCStatusNewData = 0x00000001
)

type pdhFmtCounterValueItemDouble struct {
	Name    *uint16
	CStatus uint32
	_       uint32
	Value   float64
}

type Query struct {
	Path    string
	query   uintptr
	counter uintptr
}

func pdhError(call string, status uintptr) error {
	return fmt.Errorf("%s: PDH status 0x%08X", call, uint32(status))
}

func (q *Query) Open() error {
	if err := dll.Load(); err != nil {
		return err
	}
	if status, _, _ := procPdhOpenQueryW.Call(0, 0, uintptr(unsafe.Pointer(&q.query))); status != 0 {
		return pdhError("PdhOpenQuery", status)
	}
	path, err := windows.UTF16PtrFromString(q.Path)
	if err != nil {
		return err
	}
	if status, _, _ := procPdhAddEnglishCounterW.Call(q.query, uintptr(unsafe.Pointer(path)), 0, uintptr(unsafe.Pointer(&q.counter))); status != 0 {
		procPdhCloseQuery.Call(q.query)
		q.query = 0
		return pdhError("PdhAddEnglishCounter "+q.Path, status)
	}
	return nil
}

func (q *Query) Collect() (map[string]float64, error) {
	if status, _, _ := procPdhCollectQueryData.Call(q.query); status != 0 {
		return nil, pdhError("PdhCollectQueryData", status)
	}
	var size, count uint32
	status, _, _ := procPdhGetFormattedCounterArray.Call(q.counter, pdhFmtDouble|pdhFmtNoCap100, uintptr(unsafe.Pointer(&size)), uintptr(unsafe.Pointer(&count)), 0)
	if status != pdhMoreData {
		return nil, pdhError("PdhGetFormattedCounterArray", status)
	}
	buf := make([]uint64, (size+7)/8)
	status, _, _ = procPdhGetFormattedCounterArray.Call(q.counter, pdhFmtDouble|pdhFmtNoCap100, uintptr(unsafe.Pointer(&size)), uintptr(unsafe.Pointer(&count)), uintptr(unsafe.Pointer(&buf[0])))
	if status != 0 {
		return nil, pdhError("PdhGetFormattedCounterArray", status)
	}
	items := unsafe.Slice((*pdhFmtCounterValueItemDouble)(unsafe.Pointer(&buf[0])), count)
	values := make(map[string]float64, count)
	for _, item := range items {
		if item.CStatus == pdhCStatusValid || item.CStatus == pdhCStatusNewData {
			values[windows.UTF16PtrToString(item.Name)] += item.Value
		}
	}
	return values, nil
}
