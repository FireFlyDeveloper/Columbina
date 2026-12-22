package types

import "testing"

func TestEffectiveMaxConcurrentJobs(t *testing.T) {
	for _, tc := range []struct{ configured, want int }{
		{0, 1}, {-1, 1}, {1, 1}, {3, 3}, {16, 16}, {17, 16},
	} {
		cfg := ConsentConfig{MaxConcurrentJobs: tc.configured}
		if got := cfg.EffectiveMaxConcurrentJobs(); got != tc.want {
			t.Errorf("configured %d: got %d, want %d", tc.configured, got, tc.want)
		}
	}
	if got := DefaultConsentConfig().MaxConcurrentJobs; got != 1 {
		t.Errorf("default slot count = %d, want 1", got)
	}
}
