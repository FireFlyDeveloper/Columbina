//go:build linux

package idle

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"time"

	"columbina/internal/types"
)

type linuxDetector struct {
	mu           sync.Mutex
	thresholdSec int
	assumeIdle   bool
	quietHours   types.QuietHours
	lastActivity time.Time
	hasIPCIdle   bool
	ipcIdleSec   int
	ipcActive    bool
	ipcUpdatedAt time.Time
	ipcSource    string
}

func newOSDetector(opts Options) Detector {
	d := &linuxDetector{
		thresholdSec: opts.ThresholdSec,
		assumeIdle:   opts.AssumeIdle,
		quietHours:   opts.QuietHours,
	}
	if opts.AssumeIdle {
		d.lastActivity = time.Now().UTC().Add(-time.Duration(opts.ThresholdSec+60) * time.Second)
	} else {
		d.lastActivity = time.Now().UTC()
	}
	return d
}

func (d *linuxDetector) ReportActivity(source string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now().UTC()
	d.lastActivity = now
	d.hasIPCIdle = true
	d.ipcIdleSec = 0
	d.ipcActive = true
	d.ipcUpdatedAt = now
	d.ipcSource = source
}

func (d *linuxDetector) ReportIdle(idleSeconds int, userActive bool, source string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now().UTC()
	d.hasIPCIdle = true
	d.ipcIdleSec = idleSeconds
	d.ipcActive = userActive
	d.ipcUpdatedAt = now
	d.ipcSource = source
	if userActive || idleSeconds == 0 {
		d.lastActivity = now
	} else {
		d.lastActivity = now.Add(-time.Duration(idleSeconds) * time.Second)
	}
}

func (d *linuxDetector) UpdateConfig(thresholdSec int, qh types.QuietHours) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if thresholdSec > 0 {
		d.thresholdSec = thresholdSec
	}
	d.quietHours = qh
}

func (d *linuxDetector) Snapshot(_ context.Context) types.IdleSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := time.Now()
	inQuiet := InQuietHours(d.quietHours, now)

	// Explicit IPC/manual telemetry takes highest priority so pause/activity triggers instantly.
	if d.hasIPCIdle && now.UTC().Sub(d.ipcUpdatedAt) < 15*time.Second {
		isIdle := !d.ipcActive && d.ipcIdleSec >= d.thresholdSec
		// If IPC reported explicit activity recently, keep userActive true.
		if d.ipcActive {
			isIdle = false
		}
		src := d.ipcSource
		if src == "" {
			src = "linux_ipc"
		}
		return types.IdleSnapshot{
			IsIdle:       isIdle && !inQuiet,
			IdleSeconds:  d.ipcIdleSec,
			Source:       src,
			UserActive:   d.ipcActive,
			InQuietHours: inQuiet,
			UpdatedAt:    now.UTC(),
		}
	}

	if d.assumeIdle {
		idleSec := int(now.UTC().Sub(d.lastActivity).Seconds())
		if idleSec < 0 {
			idleSec = 0
		}
		return types.IdleSnapshot{
			IsIdle:       idleSec >= d.thresholdSec && !inQuiet,
			IdleSeconds:  idleSec,
			Source:       "assume_idle",
			UserActive:   idleSec < d.thresholdSec,
			InQuietHours: inQuiet,
			UpdatedAt:    now.UTC(),
		}
	}

	// Probe interactive PTY access/modify times as a local owner-activity heuristic.
	latest := d.lastActivity
	if ptsTime := latestTTYActivity(); ptsTime.After(latest) {
		latest = ptsTime
	}
	idleSec := int(now.UTC().Sub(latest).Seconds())
	if idleSec < 0 {
		idleSec = 0
	}
	isIdle := idleSec >= d.thresholdSec
	return types.IdleSnapshot{
		IsIdle:       isIdle && !inQuiet,
		IdleSeconds:  idleSec,
		Source:       "linux_tty",
		UserActive:   !isIdle,
		InQuietHours: inQuiet,
		UpdatedAt:    now.UTC(),
	}
}

func latestTTYActivity() time.Time {
	var latest time.Time
	matches, _ := filepath.Glob("/dev/pts/*")
	for _, p := range matches {
		if filepath.Base(p) == "ptmx" {
			continue
		}
		if st, err := os.Stat(p); err == nil {
			if st.ModTime().UTC().After(latest) {
				latest = st.ModTime().UTC()
			}
		}
	}
	return latest
}
