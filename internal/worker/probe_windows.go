//go:build windows

package worker

import (
	"os/exec"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const createNoWindow = 0x08000000

func hideCommandWindow(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow:    true,
		CreationFlags: createNoWindow,
	}
}

var (
	kernel32                 = syscall.NewLazyDLL("kernel32.dll")
	procGlobalMemoryStatusEx = kernel32.NewProc("GlobalMemoryStatusEx")
	procGetSystemTimes       = kernel32.NewProc("GetSystemTimes")

	cpuSampleMu  sync.Mutex
	prevIdle     uint64
	prevKernel   uint64
	prevUser     uint64
	prevCPUAt    time.Time
	lastCPUUsage int
	hasCPUSample bool
)

type memoryStatusEx struct {
	DwLength                uint32
	DwMemoryLoad            uint32
	UllTotalPhys            uint64
	UllAvailPhys            uint64
	UllTotalPageFile        uint64
	UllAvailPageFile        uint64
	UllTotalVirtual         uint64
	UllAvailVirtual         uint64
	UllAvailExtendedVirtual uint64
}

func ftToUint64(ft windows.Filetime) uint64 {
	return uint64(ft.HighDateTime)<<32 | uint64(ft.LowDateTime)
}

func probeSystemResources(dataDir string) (ramMB, availRAMMB, freeDiskMB, cpuUsagePct int, sampled bool) {
	ms := memoryStatusEx{DwLength: uint32(unsafe.Sizeof(memoryStatusEx{}))}
	if r, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&ms))); r != 0 {
		ramMB = int(ms.UllTotalPhys / (1024 * 1024))
		availRAMMB = int(ms.UllAvailPhys / (1024 * 1024))
		if availRAMMB > ramMB {
			availRAMMB = ramMB
		}
		if availRAMMB < 0 {
			availRAMMB = 0
		}
	}
	ptr, err := windows.UTF16PtrFromString(dataDir)
	if err == nil {
		var freeBytesAvail, totalBytes, totalFree uint64
		if windows.GetDiskFreeSpaceEx(ptr, &freeBytesAvail, &totalBytes, &totalFree) == nil {
			freeDiskMB = int(freeBytesAvail / (1024 * 1024))
		}
	}
	var idleFT, kernelFT, userFT windows.Filetime
	if r, _, _ := procGetSystemTimes.Call(
		uintptr(unsafe.Pointer(&idleFT)),
		uintptr(unsafe.Pointer(&kernelFT)),
		uintptr(unsafe.Pointer(&userFT)),
	); r != 0 {
		cpuUsagePct = sampleWindowsCPU(ftToUint64(idleFT), ftToUint64(kernelFT), ftToUint64(userFT), time.Now())
	}
	return ramMB, availRAMMB, freeDiskMB, cpuUsagePct, ramMB > 0
}

func sampleWindowsCPU(idle, kernel, user uint64, now time.Time) int {
	cpuSampleMu.Lock()
	defer cpuSampleMu.Unlock()
	if !hasCPUSample {
		prevIdle = idle
		prevKernel = kernel
		prevUser = user
		prevCPUAt = now
		hasCPUSample = true
		return 0
	}
	if now.Sub(prevCPUAt) < 250*time.Millisecond || kernel < prevKernel || user < prevUser || idle < prevIdle {
		return lastCPUUsage
	}
	// On Windows, kernel time includes idle time.
	totalDelta := (kernel - prevKernel) + (user - prevUser)
	if totalDelta == 0 {
		return lastCPUUsage
	}
	idleDelta := idle - prevIdle
	var busy uint64
	if totalDelta >= idleDelta {
		busy = totalDelta - idleDelta
	}
	pct := int((busy * 100) / totalDelta)
	if pct < 0 {
		pct = 0
	} else if pct > 100 {
		pct = 100
	}
	prevIdle = idle
	prevKernel = kernel
	prevUser = user
	prevCPUAt = now
	lastCPUUsage = pct
	return pct
}
