//go:build windows

package worker

import (
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	kernel32                 = syscall.NewLazyDLL("kernel32.dll")
	procGlobalMemoryStatusEx = kernel32.NewProc("GlobalMemoryStatusEx")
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

func probeMemAndDisk(dataDir string) (ramMB, freeDiskMB int) {
	ms := memoryStatusEx{DwLength: uint32(unsafe.Sizeof(memoryStatusEx{}))}
	if r, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&ms))); r != 0 {
		ramMB = int(ms.UllTotalPhys / (1024 * 1024))
	}
	ptr, err := windows.UTF16PtrFromString(dataDir)
	if err == nil {
		var freeBytesAvail, totalBytes, totalFree uint64
		if windows.GetDiskFreeSpaceEx(ptr, &freeBytesAvail, &totalBytes, &totalFree) == nil {
			freeDiskMB = int(freeBytesAvail / (1024 * 1024))
		}
	}
	return ramMB, freeDiskMB
}
