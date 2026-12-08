package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"

	"kairo/internal/processidentity"
)

type treeHandle struct {
	job   windows.Handle
	group bool
}

func attachTree(cmd *exec.Cmd, name string) (*treeHandle, error) {
	h := &treeHandle{group: cmd.SysProcAttr != nil && cmd.SysProcAttr.CreationFlags&windows.CREATE_NEW_PROCESS_GROUP != 0}
	var named *uint16
	if name != "" {
		p, err := windows.UTF16PtrFromString(name)
		if err != nil {
			return h, err
		}
		named = p
	}
	job, err := windows.CreateJobObject(nil, named)
	if err != nil {
		return h, fmt.Errorf("create job object: %w", err)
	}
	var limits windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_BREAKAWAY_OK
	if _, err = windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		windows.CloseHandle(job)
		return h, fmt.Errorf("configure job object: %w", err)
	}
	process, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE|windows.PROCESS_DUP_HANDLE, false, uint32(cmd.Process.Pid))
	if err != nil {
		windows.CloseHandle(job)
		return h, fmt.Errorf("open launcher: %w", err)
	}
	defer windows.CloseHandle(process)
	if err = windows.AssignProcessToJobObject(job, process); err != nil {
		windows.CloseHandle(job)
		return h, fmt.Errorf("assign launcher to job object: %w", err)
	}
	h.job = job
	if named != nil {
		var held windows.Handle
		if err = windows.DuplicateHandle(windows.CurrentProcess(), job, process, &held, jobObjectQuery, false, 0); err != nil {
			return h, fmt.Errorf("hand the job object to the launcher: %w", err)
		}
	}
	return h, nil
}

func (h *treeHandle) close() {
	if h != nil && h.job != 0 {
		windows.CloseHandle(h.job)
		h.job = 0
	}
}

type jobBasicAccounting struct {
	TotalUserTime, TotalKernelTime, ThisPeriodTotalUserTime, ThisPeriodTotalKernelTime int64
	TotalPageFaultCount, TotalProcesses, ActiveProcesses, TotalTerminatedProcesses     uint32
}

func (h *treeHandle) activeProcesses() (int, error) {
	var info jobBasicAccounting
	if err := windows.QueryInformationJobObject(h.job, windows.JobObjectBasicAccountingInformation, uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info)), nil); err != nil {
		return 0, err
	}
	return int(info.ActiveProcesses), nil
}

var errNoGracefulStop = errors.New("no graceful stop channel to this attempt (launched before force stop support, or by an earlier executor instance)")

func (e *Local) stopLauncherTree(ctx context.Context, t processTree) error {
	if t.handle == nil || !t.handle.group || t.pid == 0 {
		return errNoGracefulStop
	}
	return ctrlBreak(ctx, t.pid)
}

func (e *Local) killLauncherTree(ctx context.Context, t processTree) error {
	var errs []error
	if t.handle != nil && t.handle.job != 0 {
		if err := windows.TerminateJobObject(t.handle.job, 1); err != nil {
			errs = append(errs, fmt.Errorf("terminate job object: %w", err))
		}
	}
	if t.pid != 0 {
		if alive, _ := t.launcherAlive(); alive {
			if err := killProcessTree(t.pid); err != nil {
				if alive, _ := t.launcherAlive(); alive {
					errs = append(errs, fmt.Errorf("kill the process tree of %d: %w", t.pid, err))
				}
			}
		}
	}
	return errors.Join(errs...)
}

func (e *Local) launcherTreeAlive(ctx context.Context, t processTree) (bool, error) {
	if t.handle != nil && t.handle.job != 0 {
		n, err := t.handle.activeProcesses()
		if err != nil {
			return false, fmt.Errorf("query job object: %w", err)
		}
		if n > 0 {
			return true, nil
		}
	}
	return t.launcherAlive()
}

const ctrlBreakHelperArg = "__kairo-ctrl-break"

func ctrlBreak(ctx context.Context, pid int) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, ctrlBreakHelperArg, strconv.Itoa(pid))
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NO_WINDOW}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("send CTRL_BREAK to %d: %w: %s", pid, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func RunHelper(args []string) {
	runShim(args)
	runOCIHelper(args)
	if len(args) != 3 || args[1] != ctrlBreakHelperArg {
		return
	}
	pid, err := strconv.Atoi(args[2])
	if err == nil {
		err = sendCtrlBreak(pid)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

func sendCtrlBreak(pid int) error {
	kernel32 := windows.NewLazySystemDLL("kernel32.dll")
	_, _, _ = kernel32.NewProc("FreeConsole").Call()
	if r, _, err := kernel32.NewProc("AttachConsole").Call(uintptr(pid)); r == 0 {
		return fmt.Errorf("attach to the console of %d: %w", pid, err)
	}
	_, _, _ = kernel32.NewProc("SetConsoleCtrlHandler").Call(0, 1)
	return windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, uint32(pid))
}

func launcherRunning(pid int, identity string) (bool, error) {
	if identity != "" {
		liveness, err := processidentity.HostProcessLiveness(pid, identity)
		if err != nil || liveness == processidentity.LivenessUnknown {
			return false, errors.Join(errors.New("launcher liveness unknown"), err)
		}
		if liveness == processidentity.LivenessAbsent {
			return false, nil
		}
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
			return false, nil
		}
		return false, err
	}
	defer windows.CloseHandle(h)
	var code uint32
	if err = windows.GetExitCodeProcess(h, &code); err != nil {
		return false, err
	}
	return code == 259, nil
}
