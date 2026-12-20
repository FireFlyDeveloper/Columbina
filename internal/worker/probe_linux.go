//go:build linux

package worker

import (
	"os/exec"

	"golang.org/x/sys/unix"
)

func hideCommandWindow(_ *exec.Cmd) {}

func probeMemAndDisk(dataDir string) (ramMB, freeDiskMB int) {
	var si unix.Sysinfo_t
	if err := unix.Sysinfo(&si); err == nil {
		total := uint64(si.Totalram) * uint64(si.Unit)
		ramMB = int(total / (1024 * 1024))
	}
	var st unix.Statfs_t
	if err := unix.Statfs(dataDir, &st); err == nil {
		avail := st.Bavail * uint64(st.Bsize)
		freeDiskMB = int(avail / (1024 * 1024))
	}
	return ramMB, freeDiskMB
}
