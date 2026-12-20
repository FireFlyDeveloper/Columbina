package worker

import (
	"strings"
	"testing"

	"columbina/internal/types"
)

func TestCriticalPressureReason(t *testing.T) {
	// Unsampled legacy capability record never triggers preemption.
	if r := criticalPressureReason(types.CapabilityRecord{RAMMB: 8192, AvailableRAMMB: 50, FreeDiskMB: 10}); r != "" {
		t.Fatalf("expected empty reason for unsampled host, got %q", r)
	}

	// Healthy host.
	if r := criticalPressureReason(types.CapabilityRecord{
		LiveResourcesSampled: true,
		RAMMB:                8192,
		AvailableRAMMB:       2048,
		FreeDiskMB:           10240,
		CPUUsagePercent:      99, // CPU alone must never preempt an in-flight job.
	}); r != "" {
		t.Fatalf("expected empty reason for healthy host (even at 99%% CPU), got %q", r)
	}

	// Critical memory pressure (>= 95% used AND < 256 MB available).
	if r := criticalPressureReason(types.CapabilityRecord{
		LiveResourcesSampled: true,
		RAMMB:                8192,
		AvailableRAMMB:       128,
		FreeDiskMB:           10240,
	}); !strings.Contains(r, "memory pressure") {
		t.Fatalf("expected critical memory pressure reason, got %q", r)
	}

	// Low free disk (< 256 MB).
	if r := criticalPressureReason(types.CapabilityRecord{
		LiveResourcesSampled: true,
		RAMMB:                8192,
		AvailableRAMMB:       2048,
		FreeDiskMB:           120,
	}); !strings.Contains(r, "low disk space") {
		t.Fatalf("expected critical low disk reason, got %q", r)
	}

	// 96% used on a huge host with 1024 MB still available does not trigger critical RAM preemption.
	if r := criticalPressureReason(types.CapabilityRecord{
		LiveResourcesSampled: true,
		RAMMB:                32768,
		AvailableRAMMB:       1024,
		FreeDiskMB:           10240,
	}); r != "" {
		t.Fatalf("expected empty reason when >= 256 MB RAM still free, got %q", r)
	}
}
