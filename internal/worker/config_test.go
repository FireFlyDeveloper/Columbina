package worker

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadConfigDefaultsAndBoundsConcurrentSlots(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config string
		want   int
	}{
		{"legacy worker config", `{"worker_id":"legacy"}`, 1},
		{"configured slots", `{"consent":{"max_concurrent_jobs":4}}`, 4},
		{"oversized config", `{"consent":{"max_concurrent_jobs":99}}`, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "worker.json"), []byte(tc.config), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := LoadConfig(dir)
			if err != nil {
				t.Fatal(err)
			}
			if got.Consent.MaxConcurrentJobs != tc.want {
				t.Fatalf("max_concurrent_jobs=%d, want %d", got.Consent.MaxConcurrentJobs, tc.want)
			}
		})
	}
}
