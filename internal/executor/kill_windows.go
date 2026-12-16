package executor

import (
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	stillActive         = 259
	treeKillRounds      = 20
	terminateWaitMillis = 2000
)

var errTreeKeptSpawning = errors.New("the tree kept starting processes")

func prepareProcessTree(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= windows.CREATE_NEW_PROCESS_GROUP
}

type treeMember struct {
	handle  windows.Handle
	created uint64
}

func processGone(err error) bool {
	return errors.Is(err, windows.ERROR_INVALID_PARAMETER) || errors.Is(err, windows.ERROR_NOT_FOUND)
}

func freshLinks() []processLink {
	links, err := processLinks()
	if err != nil {
		return nil
	}
	return links
}

func deniedChildGone(links, fresh []processLink, l processLink) bool {
	if fresh == nil || hasChildren(links, l.pid) {
		return false
	}
	return !slices.Contains(fresh, l) || exitedThoughDenied(l.pid)
}

func exitedThoughDenied(pid uint32) bool {
	if h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, pid); err == nil {
		defer windows.CloseHandle(h)
		event, err := windows.WaitForSingleObject(h, 0)
		return err == nil && event == windows.WAIT_OBJECT_0
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h)
	var code uint32
	return windows.GetExitCodeProcess(h, &code) == nil && code != stillActive
}

func hasChildren(links []processLink, pid uint32) bool {
	for _, l := range links {
		if l.parent == pid && l.pid != pid {
			return true
		}
	}
	return false
}

func openTreeMember(pid uint32) (treeMember, error) {
	h, err := windows.OpenProcess(windows.PROCESS_TERMINATE|windows.PROCESS_QUERY_LIMITED_INFORMATION|windows.SYNCHRONIZE, false, pid)
	if err != nil {
		return treeMember{}, err
	}
	var created, exited, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &created, &exited, &kernel, &user); err != nil {
		windows.CloseHandle(h)
		return treeMember{}, err
	}
	return treeMember{handle: h, created: uint64(created.HighDateTime)<<32 | uint64(created.LowDateTime)}, nil
}

func (m treeMember) exited() bool {
	if event, err := windows.WaitForSingleObject(m.handle, 0); err == nil && event == windows.WAIT_OBJECT_0 {
		return true
	}
	var code uint32
	return windows.GetExitCodeProcess(m.handle, &code) == nil && code != stillActive
}

func (m treeMember) terminate() error {
	if m.exited() {
		return nil
	}
	err := windows.TerminateProcess(m.handle, 1)
	if err == nil || m.exited() {
		return nil
	}
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		if event, werr := windows.WaitForSingleObject(m.handle, terminateWaitMillis); werr == nil && event == windows.WAIT_OBJECT_0 {
			return nil
		}
	}
	return err
}

type processLink struct{ pid, parent uint32 }

func processLinks() ([]processLink, error) {
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return nil, err
	}
	defer windows.CloseHandle(snap)
	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	var out []processLink
	for err = windows.Process32First(snap, &entry); err == nil; err = windows.Process32Next(snap, &entry) {
		out = append(out, processLink{pid: entry.ProcessID, parent: entry.ParentProcessID})
	}
	if !errors.Is(err, windows.ERROR_NO_MORE_FILES) {
		return nil, err
	}
	return out, nil
}

func killProcessTree(pid int) error {
	if pid <= 0 {
		return nil
	}
	root, err := openTreeMember(uint32(pid))
	if err != nil {
		if processGone(err) {
			return nil
		}
		return fmt.Errorf("open process %d: %w", pid, err)
	}
	known := map[uint32]treeMember{uint32(pid): root}
	defer func() {
		for _, m := range known {
			windows.CloseHandle(m.handle)
		}
	}()
	refused := map[uint32]bool{}
	denied := map[processLink]error{}
	var errs []error
	if err := root.terminate(); err != nil {
		errs = append(errs, fmt.Errorf("terminate process %d: %w", pid, err))
	}
	for round := 0; ; round++ {
		links, err := processLinks()
		if err != nil {
			return errors.Join(append(errs, fmt.Errorf("list the processes under %d: %w", pid, err))...)
		}
		found := false
		var fresh []processLink
		freshRead := false
		gone := func(l processLink) bool {
			if !freshRead {
				fresh, freshRead = freshLinks(), true
			}
			return deniedChildGone(links, fresh, l)
		}
		for _, l := range links {
			parent, ok := known[l.parent]
			if !ok || refused[l.pid] || l.pid == l.parent {
				continue
			}
			if _, seen := known[l.pid]; seen {
				continue
			}
			m, err := openTreeMember(l.pid)
			if err != nil {
				if !processGone(err) && !(errors.Is(err, windows.ERROR_ACCESS_DENIED) && gone(l)) {
					refused[l.pid] = true
					if errors.Is(err, windows.ERROR_ACCESS_DENIED) && !hasChildren(links, l.pid) {
						denied[l] = err
					} else {
						errs = append(errs, fmt.Errorf("open process %d (under %d): %w", l.pid, pid, err))
					}
				}
				continue
			}
			if m.created < parent.created {
				windows.CloseHandle(m.handle)
				continue
			}
			known[l.pid] = m
			found = true
			if err := m.terminate(); err != nil {
				errs = append(errs, fmt.Errorf("terminate process %d (under %d): %w", l.pid, pid, err))
			}
		}
		if !found {
			break
		}
		if round == treeKillRounds {
			errs = append(errs, fmt.Errorf("%w under %d", errTreeKeptSpawning, pid))
			break
		}
	}
	for deadline := time.Now().Add(deniedWait); len(denied) > 0; time.Sleep(100 * time.Millisecond) {
		links := freshLinks()
		for l := range denied {
			if links != nil && !slices.Contains(links, l) || exitedThoughDenied(l.pid) {
				delete(denied, l)
			}
		}
		if len(denied) == 0 || time.Now().After(deadline) {
			break
		}
	}
	for l, err := range denied {
		errs = append(errs, fmt.Errorf("open process %d (under %d): %w", l.pid, pid, err))
	}
	return errors.Join(errs...)
}

const deniedWait = 2 * time.Second
