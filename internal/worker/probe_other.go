//go:build !linux && !windows

package worker

import "os/exec"

func hideCommandWindow(_ *exec.Cmd) {}

func probeSystemResources(_ string) (ramMB, availRAMMB, freeDiskMB, cpuUsagePct int, sampled bool) {
	return 0, 0, 0, 0, false
}
