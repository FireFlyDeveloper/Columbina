package scheduler

import (
	"testing"
	"time"

	"columbina/internal/types"
)

func baseWorker(now time.Time) *types.Worker {
	return &types.Worker{
		ID:         "wrk_1",
		Status:     types.WorkerIdle,
		LastSeenAt: &now,
		Consent: types.ConsentConfig{
			OptedIn:   true,
			Paused:    false,
			GPUPolicy: types.GPUPolicyIdleOnly,
		},
		Idle: types.IdleSnapshot{
			IsIdle:     true,
			UserActive: false,
			UpdatedAt:  now,
		},
		Capabilities: types.CapabilityRecord{
			OS:              "linux",
			Arch:            "amd64",
			CPUCores:        8,
			RAMMB:           16384,
			FreeDiskMB:      50000,
			GPUs:            []types.GPUInfo{{Name: "RTX", Vendor: "nvidia", VRAMMB: 8192}},
			Runtimes:        []string{"go", "python3"},
			Codecs:          []string{"h264"},
			StorageMounts:   []string{"media", "models"},
			SandboxBackends: []string{"linux_namespace"},
		},
	}
}

func TestMatchFailClosed(t *testing.T) {
	now := time.Now().UTC()
	w := baseWorker(now)

	job := &types.Job{
		Requirements: types.JobRequirements{
			OS:               "linux",
			Arch:             "amd64",
			MinCPUCores:      4,
			MinRAMMB:         4096,
			MinFreeDiskMB:    1000,
			RequireGPU:       true,
			MinVRAMMB:        8192,
			RequiredRuntimes: []string{"go"},
			RequiredCodecs:   []string{"h264"},
			RequiredMounts:   []string{"media"},
			SandboxProfile:   "strict",
		},
	}
	if ok, reasons := Match(w, job, now, 30*time.Second); !ok {
		t.Fatalf("expected match, got reasons: %v", reasons)
	}

	// OS mismatch
	osJob := *job
	osJob.Requirements.OS = "windows"
	if ok, _ := Match(w, &osJob, now, 30*time.Second); ok {
		t.Fatal("expected OS mismatch rejection")
	}

	// Missing mount
	mountJob := *job
	mountJob.Requirements.RequiredMounts = []string{"unmounted"}
	if ok, _ := Match(w, &mountJob, now, 30*time.Second); ok {
		t.Fatal("expected missing mount rejection")
	}

	// Missing runtime
	rtJob := *job
	rtJob.Requirements.RequiredRuntimes = []string{"nonexistent"}
	if ok, _ := Match(w, &rtJob, now, 30*time.Second); ok {
		t.Fatal("expected missing runtime rejection")
	}

	// Insufficient VRAM
	gpuJob := *job
	gpuJob.Requirements.MinVRAMMB = 24576
	if ok, _ := Match(w, &gpuJob, now, 30*time.Second); ok {
		t.Fatal("expected insufficient VRAM rejection")
	}

	// Owner active / GPU disabled
	wActive := *w
	wActive.Idle.IsIdle = false
	wActive.Idle.UserActive = true
	if ok, _ := Match(&wActive, job, now, 30*time.Second); ok {
		t.Fatal("expected owner-active rejection")
	}

	// Quiet hours
	wQuiet := *w
	wQuiet.Idle.InQuietHours = true
	if ok, _ := Match(&wQuiet, job, now, 30*time.Second); ok {
		t.Fatal("expected quiet-hours rejection")
	}

	// Not opted in
	wNoOpt := *w
	wNoOpt.Consent.OptedIn = false
	if ok, _ := Match(&wNoOpt, job, now, 30*time.Second); ok {
		t.Fatal("expected opt-in rejection")
	}

	// Strict sandbox missing
	wNoSB := *w
	wNoSB.Capabilities.SandboxBackends = nil
	if ok, _ := Match(&wNoSB, job, now, 30*time.Second); ok {
		t.Fatal("expected strict sandbox rejection")
	}
}
