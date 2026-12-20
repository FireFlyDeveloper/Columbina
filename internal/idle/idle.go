package idle

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"columbina/internal/types"
)

// Options configures host idle detection.
type Options struct {
	ThresholdSec         int
	AssumeIdle           bool // explicit opt-in for headless servers/tests with no interactive desktop
	RequireTrayTelemetry bool // Windows Session 0 fail-closed default: assume user active if tray stops reporting
	QuietHours           types.QuietHours
}

// Detector tracks owner interactive idle state and quiet hours.
type Detector interface {
	Snapshot(ctx context.Context) types.IdleSnapshot
	ReportActivity(source string)
	ReportIdle(idleSeconds int, userActive bool, source string)
	UpdateConfig(thresholdSec int, qh types.QuietHours)
}

// NewDetector creates the OS-specific idle detector.
func NewDetector(opts Options) Detector {
	if opts.ThresholdSec <= 0 {
		opts.ThresholdSec = 300
	}
	return newOSDetector(opts)
}

// InQuietHours reports whether now (local clock) falls inside the configured HH:MM quiet-hours window.
// Supports windows that cross midnight (e.g., 22:00 to 07:00).
func InQuietHours(qh types.QuietHours, now time.Time) bool {
	if !qh.Enabled {
		return false
	}
	startMin, err := parseHHMM(qh.Start)
	if err != nil {
		return false
	}
	endMin, err := parseHHMM(qh.End)
	if err != nil {
		return false
	}
	if startMin == endMin {
		return false
	}
	cur := now.Hour()*60 + now.Minute()
	if startMin < endMin {
		return cur >= startMin && cur < endMin
	}
	// Overnight wrap (e.g., 22:00 -> 07:00).
	return cur >= startMin || cur < endMin
}

func parseHHMM(s string) (int, error) {
	parts := strings.Split(strings.TrimSpace(s), ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid HH:MM: %q", s)
	}
	h, err := strconv.Atoi(parts[0])
	if err != nil || h < 0 || h > 23 {
		return 0, fmt.Errorf("invalid hour: %q", s)
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil || m < 0 || m > 59 {
		return 0, fmt.Errorf("invalid minute: %q", s)
	}
	return h*60 + m, nil
}
