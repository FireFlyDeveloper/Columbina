package worker

import (
	"testing"

	"columbina/internal/types"
)

func TestLocalWorkerAlwaysReadyOutsideHostIdleGate(t *testing.T) {
	agent := &Agent{}
	cfg := Config{
		LocalToCoordinator: true,
		Consent:            types.ConsentConfig{OptedIn: true},
	}
	activeSnapshot := types.IdleSnapshot{IsIdle: false, UserActive: true, InQuietHours: true}

	if got := agent.currentStatus(cfg, activeSnapshot, "", false); got != types.WorkerIdle {
		t.Fatalf("local worker status while coordinator host is active = %q, want idle/ready", got)
	}
	if got := agent.currentStatus(cfg, activeSnapshot, "job-1", false); got != types.WorkerBusy {
		t.Fatalf("local worker status with an active job = %q, want busy", got)
	}
	cfg.Consent.Paused = true
	if got := agent.currentStatus(cfg, activeSnapshot, "", false); got != types.WorkerPaused {
		t.Fatalf("paused local worker status = %q, want paused", got)
	}
	cfg.Consent.Paused = false
	if got := agent.currentStatus(cfg, activeSnapshot, "", true); got != types.WorkerRevoked {
		t.Fatalf("revoked local worker status = %q, want revoked", got)
	}

	cfg.LocalToCoordinator = false
	if got := agent.currentStatus(cfg, activeSnapshot, "", false); got != types.WorkerPaired {
		t.Fatalf("remote worker status while owner is active = %q, want paired", got)
	}
}
