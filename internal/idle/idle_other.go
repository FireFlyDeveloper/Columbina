//go:build !linux && !windows

package idle

import (
	"context"
	"sync"
	"time"

	"columbina/internal/types"
)

type otherDetector struct {
	mu           sync.Mutex
	thresholdSec int
	assumeIdle   bool
	quietHours   types.QuietHours
	active       bool
	idleSec      int
}

func newOSDetector(opts Options) Detector {
	return &otherDetector{thresholdSec: opts.ThresholdSec, assumeIdle: opts.AssumeIdle, quietHours: opts.QuietHours, active: !opts.AssumeIdle}
}

func (d *otherDetector) ReportActivity(string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.active = true
	d.idleSec = 0
}

func (d *otherDetector) ReportIdle(idleSeconds int, userActive bool, _ string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.idleSec = idleSeconds
	d.active = userActive
}

func (d *otherDetector) UpdateConfig(thresholdSec int, qh types.QuietHours) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if thresholdSec > 0 {
		d.thresholdSec = thresholdSec
	}
	d.quietHours = qh
}

func (d *otherDetector) Snapshot(_ context.Context) types.IdleSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	inQuiet := InQuietHours(d.quietHours, now)
	isIdle := !d.active && (d.assumeIdle || d.idleSec >= d.thresholdSec) && !inQuiet
	return types.IdleSnapshot{IsIdle: isIdle, IdleSeconds: d.idleSec, Source: "generic", UserActive: !isIdle, InQuietHours: inQuiet, UpdatedAt: now.UTC()}
}
