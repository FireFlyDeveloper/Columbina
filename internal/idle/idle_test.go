package idle

import (
	"context"
	"testing"
	"time"

	"columbina/internal/types"
)

func TestInQuietHoursOvernightAndSameDay(t *testing.T) {
	overnight := types.QuietHours{Enabled: true, Start: "22:00", End: "07:00"}
	if !InQuietHours(overnight, time.Date(2026, 12, 20, 23, 30, 0, 0, time.UTC)) {
		t.Fatal("expected 23:30 in 22:00-07:00")
	}
	if !InQuietHours(overnight, time.Date(2026, 12, 20, 6, 59, 0, 0, time.UTC)) {
		t.Fatal("expected 06:59 in 22:00-07:00")
	}
	if InQuietHours(overnight, time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)) {
		t.Fatal("expected 12:00 outside 22:00-07:00")
	}

	day := types.QuietHours{Enabled: true, Start: "09:00", End: "17:00"}
	if !InQuietHours(day, time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)) {
		t.Fatal("expected 10:00 in 09:00-17:00")
	}
	if InQuietHours(day, time.Date(2026, 12, 20, 18, 0, 0, 0, time.UTC)) {
		t.Fatal("expected 18:00 outside 09:00-17:00")
	}
}

func TestDetectorActivityOverridesIdle(t *testing.T) {
	det := NewDetector(Options{ThresholdSec: 60, AssumeIdle: true})
	snap := det.Snapshot(context.Background())
	if !snap.IsIdle {
		t.Fatalf("expected initially idle, got %+v", snap)
	}
	det.ReportActivity("owner_mouse")
	snap = det.Snapshot(context.Background())
	if snap.IsIdle || !snap.UserActive {
		t.Fatalf("expected active after ReportActivity, got %+v", snap)
	}
	det.ReportIdle(120, false, "tray")
	snap = det.Snapshot(context.Background())
	if !snap.IsIdle || snap.UserActive {
		t.Fatalf("expected idle after ReportIdle(120), got %+v", snap)
	}
}
