//go:build windows

package idle

import (
	"context"
	"fmt"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"columbina/internal/types"
)

var (
	user32               = syscall.NewLazyDLL("user32.dll")
	kernel32             = syscall.NewLazyDLL("kernel32.dll")
	procGetLastInputInfo = user32.NewProc("GetLastInputInfo")
	procGetTickCount     = kernel32.NewProc("GetTickCount")
)

type lastInputInfo struct {
	CbSize uint32
	DwTime uint32
}

// GetInteractiveIdleDuration queries Win32 GetLastInputInfo + GetTickCount from an interactive
// user desktop session (must run inside `columbina tray`, NOT Session 0 worker service).
// Uses wraparound-safe uint32 subtraction to avoid 49.7-day tick overflow bugs.
func GetInteractiveIdleDuration() (time.Duration, error) {
	info := lastInputInfo{
		CbSize: uint32(unsafe.Sizeof(lastInputInfo{})),
	}
	r1, _, err := procGetLastInputInfo.Call(uintptr(unsafe.Pointer(&info)))
	if r1 == 0 {
		return 0, fmt.Errorf("GetLastInputInfo failed: %w", err)
	}
	tick, _, _ := procGetTickCount.Call()
	elapsedMS := uint32(tick) - info.DwTime
	return time.Duration(elapsedMS) * time.Millisecond, nil
}

type windowsDetector struct {
	mu                   sync.Mutex
	thresholdSec         int
	assumeIdle           bool
	requireTrayTelemetry bool
	quietHours           types.QuietHours
	lastReportAt         time.Time
	reportedIdleSec      int
	reportedActive       bool
	reportedSource       string
}

func newOSDetector(opts Options) Detector {
	return &windowsDetector{
		thresholdSec:         opts.ThresholdSec,
		assumeIdle:           opts.AssumeIdle,
		requireTrayTelemetry: opts.RequireTrayTelemetry,
		quietHours:           opts.QuietHours,
		reportedActive:       !opts.AssumeIdle,
	}
}

func (d *windowsDetector) ReportActivity(source string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastReportAt = time.Now().UTC()
	d.reportedIdleSec = 0
	d.reportedActive = true
	d.reportedSource = source
}

func (d *windowsDetector) ReportIdle(idleSeconds int, userActive bool, source string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastReportAt = time.Now().UTC()
	d.reportedIdleSec = idleSeconds
	d.reportedActive = userActive
	d.reportedSource = source
}

func (d *windowsDetector) UpdateConfig(thresholdSec int, qh types.QuietHours) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if thresholdSec > 0 {
		d.thresholdSec = thresholdSec
	}
	d.quietHours = qh
}

func (d *windowsDetector) Snapshot(_ context.Context) types.IdleSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	inQuiet := InQuietHours(d.quietHours, now)

	if !d.lastReportAt.IsZero() && now.UTC().Sub(d.lastReportAt) <= 10*time.Second {
		isIdle := !d.reportedActive && d.reportedIdleSec >= d.thresholdSec && !inQuiet
		src := d.reportedSource
		if src == "" {
			src = "windows_tray_named_pipe"
		}
		return types.IdleSnapshot{
			IsIdle:       isIdle,
			IdleSeconds:  d.reportedIdleSec,
			Source:       src,
			UserActive:   d.reportedActive,
			InQuietHours: inQuiet,
			UpdatedAt:    now.UTC(),
		}
	}

	if d.assumeIdle && !d.requireTrayTelemetry {
		return types.IdleSnapshot{
			IsIdle:       !inQuiet,
			IdleSeconds:  d.thresholdSec + 60,
			Source:       "assume_idle",
			UserActive:   false,
			InQuietHours: inQuiet,
			UpdatedAt:    now.UTC(),
		}
	}

	// Session 0 cannot read GetLastInputInfo directly; fail closed if tray helper has not reported recently.
	return types.IdleSnapshot{
		IsIdle:       false,
		IdleSeconds:  0,
		Source:       "windows_session0_awaiting_tray",
		UserActive:   true,
		InQuietHours: inQuiet,
		UpdatedAt:    now.UTC(),
	}
}
