//go:build linux

package worker

import "testing"

func TestParseProcMeminfo(t *testing.T) {
	sample := `MemTotal:        7995200 kB
MemFree:          268648 kB
MemAvailable:    2694992 kB
Buffers:          107824 kB
`
	totalMB, availMB := parseProcMeminfo(sample)
	if totalMB != 7807 {
		t.Fatalf("expected totalMB=7807, got %d", totalMB)
	}
	if availMB != 2631 {
		t.Fatalf("expected availMB=2631, got %d", availMB)
	}

	// Missing MemAvailable should return zeros so caller falls back cleanly.
	if tMB, aMB := parseProcMeminfo("MemTotal: 8192 kB\nMemFree: 4096 kB\n"); tMB != 0 || aMB != 0 {
		t.Fatalf("expected 0,0 when MemAvailable missing, got %d,%d", tMB, aMB)
	}
}

func TestParseProcStatCPU(t *testing.T) {
	sample := `cpu  1000 200 300 4000 500 0 100 0 0 0
cpu0 500 100 150 2000 250 0 50 0 0 0
`
	total, idle, ok := parseProcStatCPU(sample)
	if !ok {
		t.Fatal("expected parseProcStatCPU ok")
	}
	if total != 6100 {
		t.Fatalf("expected total=6100, got %d", total)
	}
	if idle != 4500 {
		t.Fatalf("expected idle=4500 (idle+iowait), got %d", idle)
	}

	if _, _, ok := parseProcStatCPU("cpu0 1 2 3 4\n"); ok {
		t.Fatal("expected false when aggregate cpu line missing")
	}
}
