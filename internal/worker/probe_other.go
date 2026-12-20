//go:build !linux && !windows

package worker

import "os/exec"

func hideCommandWindow(_ *exec.Cmd) {}

func probeMemAndDisk(_ string) (ramMB, freeDiskMB int) {
	return 0, 0
}
