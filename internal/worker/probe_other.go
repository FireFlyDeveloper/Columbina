//go:build !linux && !windows

package worker

func probeMemAndDisk(_ string) (ramMB, freeDiskMB int) {
	return 0, 0
}
