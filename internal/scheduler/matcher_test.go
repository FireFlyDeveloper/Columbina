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

func TestLocalWorkerRemainsSchedulableWhenCoordinatorHostIsActive(t *testing.T) {
	now := time.Now().UTC()
	local := baseWorker(now)
	local.Capabilities.IsLocal = true
	local.Idle = types.IdleSnapshot{IsIdle: false, UserActive: true, InQuietHours: true, UpdatedAt: now}
	job := &types.Job{Requirements: types.JobRequirements{OS: "linux", Arch: "amd64", MinCPUCores: 4}}

	if ok, reasons := Match(local, job, now, 30*time.Second); !ok {
		t.Fatalf("local worker should ignore host-idle and quiet-hours gating, got: %v", reasons)
	}

	paused := *local
	paused.Consent.Paused = true
	if ok, _ := Match(&paused, job, now, 30*time.Second); ok {
		t.Fatal("local worker must still respect owner pause")
	}

	limited := *local
	limited.Consent.MaxHostCPUPercent = 80
	limited.Capabilities.LiveResourcesSampled = true
	limited.Capabilities.CPUUsagePercent = 95
	if ok, _ := Match(&limited, job, now, 30*time.Second); ok {
		t.Fatal("local worker must still respect host CPU resource limits")
	}

	remote := *local
	remote.Capabilities.IsLocal = false
	remote.Consent.MaxHostCPUPercent = 0
	remote.Capabilities.LiveResourcesSampled = false
	if ok, _ := Match(&remote, job, now, 30*time.Second); ok {
		t.Fatal("remote workers must continue respecting host-idle gating")
	}
}

func TestAllowDispatchPolicies(t *testing.T) {
	now := time.Now().UTC()
	local := baseWorker(now)
	local.ID = "wrk_local"
	local.Capabilities.IsLocal = true

	remoteIdle := baseWorker(now)
	remoteIdle.ID = "wrk_remote_idle"

	remotePaused := baseWorker(now)
	remotePaused.ID = "wrk_remote_paused"
	remotePaused.Status = types.WorkerPaused
	remotePaused.Consent.Paused = true

	remoteStale := baseWorker(now)
	remoteStale.ID = "wrk_remote_stale"
	old := now.Add(-60 * time.Second)
	remoteStale.LastSeenAt = &old

	remoteIncompatible := baseWorker(now)
	remoteIncompatible.ID = "wrk_remote_win"
	remoteIncompatible.Capabilities.OS = "windows"

	cfg := RoutingConfig{
		DefaultPolicy:      types.PolicyPreferRemote,
		DefaultFallbackSec: 15,
		StaleWorkerAfter:   20 * time.Second,
	}

	freshJob := &types.Job{
		CreatedAt: now,
		UpdatedAt: now,
		Requirements: types.JobRequirements{
			OS: "linux",
		},
	}

	// 1. prefer_remote with no remote workers -> immediate local dispatch.
	if ok, reasons := AllowDispatch(local, freshJob, []types.Worker{*local}, cfg, now); !ok {
		t.Fatalf("expected immediate local fallback with no remotes, got %v", reasons)
	}

	// 2. prefer_remote with only stale or incompatible remote -> immediate local dispatch.
	if ok, reasons := AllowDispatch(local, freshJob, []types.Worker{*local, *remoteStale, *remoteIncompatible}, cfg, now); !ok {
		t.Fatalf("expected immediate local fallback when remotes are stale/incompatible, got %v", reasons)
	}

	// 3. prefer_remote with idle eligible remote -> remote allowed immediately, local held.
	allWithIdle := []types.Worker{*local, *remoteIdle}
	if ok, reasons := AllowDispatch(remoteIdle, freshJob, allWithIdle, cfg, now); !ok {
		t.Fatalf("expected idle remote allowed, got %v", reasons)
	}
	if ok, _ := AllowDispatch(local, freshJob, allWithIdle, cfg, now); ok {
		t.Fatal("expected local held when idle eligible remote is online")
	}

	// After fallback wait elapses, local may claim even if remote hasn't polled yet.
	agedJob := *freshJob
	agedJob.CreatedAt = now.Add(-20 * time.Second)
	agedJob.UpdatedAt = agedJob.CreatedAt
	if ok, reasons := AllowDispatch(local, &agedJob, allWithIdle, cfg, now); !ok {
		t.Fatalf("expected local allowed after fallback window, got %v", reasons)
	}

	// 4. prefer_remote with paused capable remote -> local held before fallback, allowed after.
	allWithPaused := []types.Worker{*local, *remotePaused}
	if ok, _ := AllowDispatch(local, freshJob, allWithPaused, cfg, now); ok {
		t.Fatal("expected local held before fallback window when capable paused remote is online")
	}
	if ok, reasons := AllowDispatch(local, &agedJob, allWithPaused, cfg, now); !ok {
		t.Fatalf("expected local allowed after fallback window with paused remote, got %v", reasons)
	}

	// 4b. prefer_remote with only busy compatible remote -> immediate local overflow without waiting fallbackWait.
	remoteBusy := baseWorker(now)
	remoteBusy.ID = "wrk_remote_busy"
	remoteBusy.Status = types.WorkerBusy
	if ok, reasons := AllowDispatch(local, freshJob, []types.Worker{*local, *remoteBusy}, cfg, now); !ok {
		t.Fatalf("expected immediate local overflow when compatible remote is busy, got %v", reasons)
	}
	// If a second compatible remote is idle, still prefer that idle remote over local.
	if ok, _ := AllowDispatch(local, freshJob, []types.Worker{*local, *remoteBusy, *remoteIdle}, cfg, now); ok {
		t.Fatal("expected local held when a second idle compatible remote is online alongside a busy remote")
	}

	// Per-job RemoteFallbackSec overrides DefaultFallbackSec.
	shortJob := *freshJob
	shortJob.Requirements.RemoteFallbackSec = 5
	shortJob.CreatedAt = now.Add(-6 * time.Second)
	shortJob.UpdatedAt = shortJob.CreatedAt
	if ok, reasons := AllowDispatch(local, &shortJob, allWithPaused, cfg, now); !ok {
		t.Fatalf("expected per-job short fallback to allow local, got %v", reasons)
	}

	// DefaultFallbackSec == 0 skips wait for paused remote, still holds minPreferenceHold for idle remote.
	zeroCfg := cfg
	zeroCfg.DefaultFallbackSec = 0
	if ok, reasons := AllowDispatch(local, freshJob, allWithPaused, zeroCfg, now); !ok {
		t.Fatalf("expected 0s fallback to allow local immediately when remote is paused, got %v", reasons)
	}
	if ok, _ := AllowDispatch(local, freshJob, allWithIdle, zeroCfg, now); ok {
		t.Fatal("expected minPreferenceHold to hold local briefly when idle remote is online")
	}

	// 5. remote_only -> never allow local even after long wait.
	roJob := agedJob
	roJob.Requirements.ExecutionPolicy = types.PolicyRemoteOnly
	if ok, _ := AllowDispatch(local, &roJob, []types.Worker{*local}, cfg, now); ok {
		t.Fatal("expected remote_only to reject local worker")
	}
	if ok, reasons := AllowDispatch(remoteIdle, &roJob, allWithIdle, cfg, now); !ok {
		t.Fatalf("expected remote_only to allow remote worker, got %v", reasons)
	}

	// 6. prefer_local -> local allowed immediately; remote held briefly when idle local is online.
	plJob := *freshJob
	plJob.Requirements.ExecutionPolicy = types.PolicyPreferLocal
	if ok, reasons := AllowDispatch(local, &plJob, allWithIdle, cfg, now); !ok {
		t.Fatalf("expected prefer_local to allow local immediately, got %v", reasons)
	}
	if ok, _ := AllowDispatch(remoteIdle, &plJob, allWithIdle, cfg, now); ok {
		t.Fatal("expected prefer_local to hold remote briefly when idle local is online")
	}
	plAged := plJob
	plAged.CreatedAt = now.Add(-5 * time.Second)
	plAged.UpdatedAt = plAged.CreatedAt
	if ok, reasons := AllowDispatch(remoteIdle, &plAged, allWithIdle, cfg, now); !ok {
		t.Fatalf("expected prefer_local to allow remote after brief hold, got %v", reasons)
	}

	// 7. Invalid policy rejected fail-closed.
	badJob := *freshJob
	badJob.Requirements.ExecutionPolicy = "unknown_mode"
	if ok, _ := AllowDispatch(remoteIdle, &badJob, allWithIdle, cfg, now); ok {
		t.Fatal("expected invalid execution policy rejection")
	}
}

func TestMatchResourcePressureAndFallback(t *testing.T) {
	now := time.Now().UTC()
	baseJob := &types.Job{
		CreatedAt: now,
		UpdatedAt: now,
		Requirements: types.JobRequirements{
			OS: "linux",
		},
	}

	// Legacy worker without LiveResourcesSampled is never falsely rejected.
	legacy := baseWorker(now)
	legacy.Capabilities.LiveResourcesSampled = false
	legacy.Capabilities.CPUUsagePercent = 99
	legacy.Capabilities.AvailableRAMMB = 100
	if ok, reasons := Match(legacy, baseJob, now, 30*time.Second); !ok {
		t.Fatalf("expected legacy unsampled worker to match, got %v", reasons)
	}

	// Healthy sampled worker matches.
	healthy := baseWorker(now)
	healthy.ID = "wrk_local_healthy"
	healthy.Capabilities.IsLocal = true
	healthy.Capabilities.LiveResourcesSampled = true
	healthy.Capabilities.CPUUsagePercent = 25
	healthy.Capabilities.AvailableRAMMB = 8192
	healthy.Capabilities.FreeDiskMB = 10240
	if ok, reasons := Match(healthy, baseJob, now, 30*time.Second); !ok {
		t.Fatalf("expected healthy sampled worker to match, got %v", reasons)
	}

	// High host CPU (>= 90%) rejected.
	highCPU := *healthy
	highCPU.Capabilities.CPUUsagePercent = 92
	if ok, _ := Match(&highCPU, baseJob, now, 30*time.Second); ok {
		t.Fatal("expected high host CPU rejection")
	}

	// High host RAM (>= 90%) rejected.
	highRAM := *healthy
	highRAM.Capabilities.AvailableRAMMB = 1000 // 15384/16384 = 93% used
	if ok, _ := Match(&highRAM, baseJob, now, 30*time.Second); ok {
		t.Fatal("expected high host RAM rejection")
	}

	// Low free disk (< 512 MB safety floor) rejected even with no job MinFreeDiskMB.
	lowDisk := *healthy
	lowDisk.Capabilities.FreeDiskMB = 256
	if ok, _ := Match(&lowDisk, baseJob, now, 30*time.Second); ok {
		t.Fatal("expected low free disk safety floor rejection")
	}

	// Job MinRAMMB rejected against AvailableRAMMB even when total RAMMB suffices.
	lowAvail := *healthy
	lowAvail.Capabilities.AvailableRAMMB = 2048 // 87% used, passes 90% host pressure check
	ramJob := *baseJob
	ramJob.Requirements.MinRAMMB = 4096
	if ok, _ := Match(&lowAvail, &ramJob, now, 30*time.Second); ok {
		t.Fatal("expected insufficient available RAM rejection")
	}

	// Under prefer_remote, overloaded remote worker is skipped and falls back to healthy local after fallbackWait.
	remoteOverloaded := baseWorker(now)
	remoteOverloaded.ID = "wrk_remote_hot"
	remoteOverloaded.Capabilities.LiveResourcesSampled = true
	remoteOverloaded.Capabilities.CPUUsagePercent = 95
	remoteOverloaded.Capabilities.AvailableRAMMB = 8192
	remoteOverloaded.Capabilities.FreeDiskMB = 10240

	cfg := RoutingConfig{
		DefaultPolicy:      types.PolicyPreferRemote,
		DefaultFallbackSec: 10,
		StaleWorkerAfter:   20 * time.Second,
	}
	all := []types.Worker{*remoteOverloaded, *healthy}
	if ok, _ := AllowDispatch(remoteOverloaded, baseJob, all, cfg, now); ok {
		t.Fatal("expected overloaded remote worker rejected by AllowDispatch")
	}
	agedJob := *baseJob
	agedJob.CreatedAt = now.Add(-12 * time.Second)
	agedJob.UpdatedAt = agedJob.CreatedAt
	if ok, reasons := AllowDispatch(healthy, &agedJob, all, cfg, now); !ok {
		t.Fatalf("expected healthy local worker fallback after wait, got %v", reasons)
	}
	// Overloaded local worker is also rejected.
	if ok, _ := AllowDispatch(&highCPU, &agedJob, []types.Worker{*remoteOverloaded, highCPU}, cfg, now); ok {
		t.Fatal("expected overloaded local worker rejected")
	}
}
