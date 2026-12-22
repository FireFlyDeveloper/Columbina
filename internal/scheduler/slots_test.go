package scheduler

import (
	"columbina/internal/types"
	"testing"
	"time"
)

func TestPreferRemoteUsesFreeSlotsInsteadOfBusyStatus(t *testing.T) {
	now := time.Now().UTC()
	local := baseWorker(now)
	local.ID = "local"
	local.Capabilities.IsLocal = true
	remote := baseWorker(now)
	remote.ID = "remote"
	remote.Status = types.WorkerBusy
	remote.Consent.MaxConcurrentJobs = 3
	job := &types.Job{CreatedAt: now, Requirements: types.JobRequirements{}}
	cfg := RoutingConfig{DefaultPolicy: types.PolicyPreferRemote, DefaultFallbackSec: 15, StaleWorkerAfter: time.Minute, WorkerLoads: map[string]WorkerLoad{"remote": {ActiveSlots: 1}}}
	workers := []types.Worker{*local, *remote}
	if ok, _ := AllowDispatch(local, job, workers, cfg, now); ok {
		t.Fatal("partially occupied remote must retain preference")
	}
	cfg.WorkerLoads["remote"] = WorkerLoad{ActiveSlots: 3}
	if ok, reasons := AllowDispatch(local, job, workers, cfg, now); !ok {
		t.Fatalf("full remote should overflow immediately: %v", reasons)
	}
	gpuJob := &types.Job{CreatedAt: now, Requirements: types.JobRequirements{RequireGPU: true}}
	cfg.WorkerLoads["remote"] = WorkerLoad{ActiveSlots: 1, GPUActive: 1}
	if ok, reasons := AllowDispatch(local, gpuJob, workers, cfg, now); !ok {
		t.Fatalf("GPU-busy remote must not hold eligible local work: %v", reasons)
	}
}
