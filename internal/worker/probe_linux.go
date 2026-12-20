//go:build linux

package worker

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

var (
	cpuSampleMu  sync.Mutex
	prevCPUTotal uint64
	prevCPUIdle  uint64
	prevCPUAt    time.Time
	lastCPUUsage int
	hasCPUSample bool
)

func hideCommandWindow(_ *exec.Cmd) {}

func probeSystemResources(dataDir string) (ramMB, availRAMMB, freeDiskMB, cpuUsagePct int, sampled bool) {
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		ramMB, availRAMMB = parseProcMeminfo(string(raw))
	}
	if ramMB <= 0 {
		var si unix.Sysinfo_t
		if err := unix.Sysinfo(&si); err == nil {
			unit := uint64(si.Unit)
			ramMB = int((uint64(si.Totalram) * unit) / (1024 * 1024))
			availBytes := (uint64(si.Freeram) + uint64(si.Bufferram)) * unit
			availRAMMB = int(availBytes / (1024 * 1024))
		}
	}
	if availRAMMB > ramMB {
		availRAMMB = ramMB
	}
	if availRAMMB < 0 {
		availRAMMB = 0
	}

	var st unix.Statfs_t
	if err := unix.Statfs(dataDir, &st); err == nil {
		avail := st.Bavail * uint64(st.Bsize)
		freeDiskMB = int(avail / (1024 * 1024))
	}

	if raw, err := os.ReadFile("/proc/stat"); err == nil {
		if total, idle, ok := parseProcStatCPU(string(raw)); ok {
			cpuUsagePct = sampleCPUUsage(total, idle, time.Now())
		}
	}

	return ramMB, availRAMMB, freeDiskMB, cpuUsagePct, ramMB > 0
}

func parseProcMeminfo(data string) (totalMB, availMB int) {
	var totalKB, availKB uint64
	var hasAvail bool
	for _, line := range strings.Split(data, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			if v, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				totalKB = v
			}
		case "MemAvailable:":
			if v, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				availKB = v
				hasAvail = true
			}
		}
	}
	if totalKB == 0 || !hasAvail {
		return 0, 0
	}
	return int(totalKB / 1024), int(availKB / 1024)
}

func parseProcStatCPU(data string) (total, idle uint64, ok bool) {
	for _, line := range strings.Split(data, "\n") {
		if !strings.HasPrefix(line, "cpu ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 5 {
			return 0, 0, false
		}
		var sum uint64
		for _, f := range fields[1:] {
			v, err := strconv.ParseUint(f, 10, 64)
			if err != nil {
				return 0, 0, false
			}
			sum += v
		}
		idleVal, _ := strconv.ParseUint(fields[4], 10, 64)
		var iowaitVal uint64
		if len(fields) > 5 {
			iowaitVal, _ = strconv.ParseUint(fields[5], 10, 64)
		}
		return sum, idleVal + iowaitVal, true
	}
	return 0, 0, false
}

func sampleCPUUsage(total, idle uint64, now time.Time) int {
	cpuSampleMu.Lock()
	defer cpuSampleMu.Unlock()
	if !hasCPUSample {
		prevCPUTotal = total
		prevCPUIdle = idle
		prevCPUAt = now
		hasCPUSample = true
		return 0
	}
	if now.Sub(prevCPUAt) < 250*time.Millisecond || total <= prevCPUTotal {
		return lastCPUUsage
	}
	totalDelta := total - prevCPUTotal
	var idleDelta uint64
	if idle >= prevCPUIdle {
		idleDelta = idle - prevCPUIdle
	}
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
	prevCPUTotal = total
	prevCPUIdle = idle
	prevCPUAt = now
	lastCPUUsage = pct
	return pct
}
