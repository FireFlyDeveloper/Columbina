//go:build windows

package procgroup

import (
	"context"
	"os"
	"os/exec"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	jobObjectCPUInfoClass           = 15
	jobObjectCPURateControlEnable   = 0x1
	jobObjectCPURateControlHardCap  = 0x4
	ctrlBreakEvent                  = 1
	jobObjectExtendedLimitInfoClass = 9
	belowNormalPriorityClass        = 0x00004000
	createNoWindow                  = 0x08000000
)

type jobObjectCPURateControlInformation struct {
	ControlFlags uint32
	CPURate      uint32
}

type windowsRunner struct{}

func newOSRunner() Runner {
	return &windowsRunner{}
}

func (r *windowsRunner) Run(ctx context.Context, cmd *exec.Cmd, limits Limits, yieldCh <-chan struct{}) (bool, error) {
	grace := defaultGrace(limits.GracePeriod)

	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return false, err
	}
	defer windows.CloseHandle(job)

	var extLimit windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	extLimit.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if limits.MemoryMB > 0 {
		extLimit.BasicLimitInformation.LimitFlags |= windows.JOB_OBJECT_LIMIT_JOB_MEMORY
		extLimit.JobMemoryLimit = uintptr(limits.MemoryMB) * 1024 * 1024
	}
	_, _ = windows.SetInformationJobObject(
		job,
		jobObjectExtendedLimitInfoClass,
		uintptr(unsafe.Pointer(&extLimit)),
		uint32(unsafe.Sizeof(extLimit)),
	)

	if limits.CPUPercent > 0 && limits.CPUPercent < 100 {
		rate := uint32(limits.CPUPercent * 100)
		if rate < 100 {
			rate = 100
		}
		if rate > 10000 {
			rate = 10000
		}
		cpuInfo := jobObjectCPURateControlInformation{
			ControlFlags: jobObjectCPURateControlEnable | jobObjectCPURateControlHardCap,
			CPURate:      rate,
		}
		_, _ = windows.SetInformationJobObject(
			job,
			jobObjectCPUInfoClass,
			uintptr(unsafe.Pointer(&cpuInfo)),
			uint32(unsafe.Sizeof(cpuInfo)),
		)
	}

	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.HideWindow = true
	cmd.SysProcAttr.CreationFlags |= windows.CREATE_NEW_PROCESS_GROUP | belowNormalPriorityClass | createNoWindow

	if err := cmd.Start(); err != nil {
		return false, err
	}

	procHandle, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(cmd.Process.Pid))
	if err == nil {
		_ = windows.AssignProcessToJobObject(job, procHandle)
		_ = windows.CloseHandle(procHandle)
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	select {
	case err := <-waitCh:
		return false, err
	case <-yieldCh:
		return terminateWindows(job, uint32(cmd.Process.Pid), limits.YieldFile, grace, waitCh)
	case <-ctx.Done():
		return terminateWindows(job, uint32(cmd.Process.Pid), limits.YieldFile, grace, waitCh)
	}
}

func terminateWindows(job windows.Handle, pid uint32, yieldFile string, grace time.Duration, waitCh <-chan error) (bool, error) {
	if yieldFile != "" {
		_ = os.WriteFile(yieldFile, []byte("yield\n"), 0o644)
	}
	_ = windows.GenerateConsoleCtrlEvent(ctrlBreakEvent, pid)
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case err := <-waitCh:
		// Guarantee any lingering GPU/child processes holding VRAM are gone.
		_ = windows.TerminateJobObject(job, 1)
		return true, err
	case <-timer.C:
		_ = windows.TerminateJobObject(job, 1)
		err := <-waitCh
		return true, err
	}
}
