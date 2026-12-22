package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"columbina/internal/adapters"
	"columbina/internal/idle"
	"columbina/internal/procgroup"
	"columbina/internal/storage"
	"columbina/internal/types"
)

func TestTriggerPreemptionYieldsEveryActiveSlot(t *testing.T) {
	ag := &Agent{
		activeJobID: "job-one",
		activeYield: make(chan struct{}),
		activeSlots: map[int64]*activeSlot{
			1: {jobID: "job-one", yield: make(chan struct{})},
			2: {jobID: "job-two", yield: make(chan struct{}), finalizing: true},
		},
	}
	if active, finalizing := ag.triggerPreemption("owner_pause_now"); !active || !finalizing {
		t.Fatalf("preemption state = active %v finalizing %v, want both true", active, finalizing)
	}
	for id, slot := range ag.activeSlots {
		select {
		case <-slot.yield:
		default:
			t.Errorf("slot %d was not yielded", id)
		}
	}
}

type blockingTestAdapter struct {
	started   chan struct{}
	release   <-chan struct{}
	active    atomic.Int32
	maxActive atomic.Int32
}

func (a *blockingTestAdapter) Name() string                 { return "blocking-test" }
func (a *blockingTestAdapter) Family() types.WorkloadFamily { return types.FamilyCIDev }
func (a *blockingTestAdapter) DefaultRequirements(json.RawMessage) (types.JobRequirements, error) {
	return types.JobRequirements{}, nil
}
func (a *blockingTestAdapter) RetryPolicy() types.RetryPolicy {
	return types.RetryPolicy{LeaseDurationSec: 30}
}
func (a *blockingTestAdapter) SandboxProfile() string { return "" }
func (a *blockingTestAdapter) Run(context.Context, *adapters.ExecutionContext) (*adapters.RunResult, error) {
	active := a.active.Add(1)
	for old := a.maxActive.Load(); active > old && !a.maxActive.CompareAndSwap(old, active); old = a.maxActive.Load() {
	}
	a.started <- struct{}{}
	<-a.release
	a.active.Add(-1)
	return &adapters.RunResult{}, nil
}

func TestPauseDuringConcurrentFinalizationYieldsEverySlot(t *testing.T) {
	var completeCalls atomic.Int32
	var yieldCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/yield"):
			yieldCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(types.LeaseHeartbeatResponse{Active: true, ExpiresAt: time.Now().Add(30 * time.Second)})
		default:
			w.WriteHeader(http.StatusCreated)
		}
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.WorkerID = "multi-slot-pause-worker"
	cfg.CoordinatorURL = srv.URL
	cfg.AssumeIdle = true
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	cfg.Consent.MaxHostRAMPercent = 100
	cfg.Consent.MinFreeDiskMB = 1
	ag := &Agent{
		dataDir: t.TempDir(), cfg: cfg, client: srv.Client(),
		detector: idle.NewDetector(idle.Options{AssumeIdle: true}),
		mapper:   storage.NewPathMapper(nil), registry: adapters.NewDefaultRegistry(),
		procRunner: procgroup.NewRunner(),
	}
	atFinalization := make(chan struct{}, 2)
	releaseFinalization := make(chan struct{})
	ag.beforeCompleteHook = func() {
		atFinalization <- struct{}{}
		<-releaseFinalization
	}
	jobs := []types.Job{
		{ID: "slot-finalize-a", Family: types.FamilyAI, Adapter: string(types.FamilyAI), Spec: json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, LeaseDurationSec: 30}},
		{ID: "slot-finalize-b", Family: types.FamilyAI, Adapter: string(types.FamilyAI), Spec: json.RawMessage(`{"batch_items":["b"],"chunk_size":1}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, LeaseDurationSec: 30}},
	}
	var wg sync.WaitGroup
	for i := range jobs {
		wg.Add(1)
		go func(job types.Job, leaseID int64) {
			defer wg.Done()
			ag.executeLease(context.Background(), job, types.Lease{ID: leaseID, JobID: job.ID, WorkerID: cfg.WorkerID, State: types.LeaseActive})
		}(jobs[i], int64(i+1))
	}
	for range jobs {
		select {
		case <-atFinalization:
		case <-time.After(5 * time.Second):
			close(releaseFinalization)
			wg.Wait()
			t.Fatal("both leases did not reach the finalization boundary")
		}
	}
	if active, finalizing := ag.triggerPreemption("owner_pause"); !active || finalizing {
		close(releaseFinalization)
		wg.Wait()
		t.Fatalf("pause at the all-slot finalization boundary: active=%v finalizing=%v, want active and not yet finalizing", active, finalizing)
	}
	close(releaseFinalization)
	wg.Wait()
	if got := completeCalls.Load(); got != 0 {
		t.Fatalf("complete calls=%d, want 0 when pause wins before per-slot finalization", got)
	}
	if got := yieldCalls.Load(); got != int32(len(jobs)) {
		t.Fatalf("yield calls=%d, want %d (one per active slot)", got, len(jobs))
	}
}

func TestPollLoopRunsMultipleLeasesConcurrentlyAndShutdownWaits(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/worker/heartbeat":
			w.WriteHeader(http.StatusOK)
		case "/api/v1/worker/poll":
			poll := polls.Add(1)
			if poll <= 2 {
				leaseID := int64(poll)
				_ = json.NewEncoder(w).Encode(types.PollResponse{Assigned: true, Job: &types.Job{ID: fmt.Sprintf("concurrent-%d", poll), Family: types.FamilyCIDev, Adapter: "blocking-test", Spec: json.RawMessage(`{}`)}, Lease: &types.Lease{ID: leaseID, JobID: fmt.Sprintf("concurrent-%d", poll), WorkerID: "worker"}})
				return
			}
			_ = json.NewEncoder(w).Encode(types.PollResponse{Assigned: false})
		case "/api/v1/worker/leases/1/complete", "/api/v1/worker/leases/2/complete":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	dataDir := t.TempDir()
	ipcAddr := filepath.Join(".", fmt.Sprintf("columbina-slots-%d.sock", time.Now().UnixNano()))
	t.Cleanup(func() { _ = os.Remove(ipcAddr) })
	cfg := DefaultConfig()
	cfg.WorkerID = "worker"
	cfg.CoordinatorURL = srv.URL
	cfg.IPCAddr = ipcAddr
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 10
	cfg.PollIntervalMS = 5
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	cfg.Consent.MaxHostRAMPercent = 100
	cfg.Consent.MinFreeDiskMB = 1
	release := make(chan struct{})
	adapter := &blockingTestAdapter{started: make(chan struct{}, 2), release: release}
	registry := adapters.NewDefaultRegistry()
	registry.Register(adapter)
	ag := &Agent{dataDir: dataDir, cfg: cfg, client: srv.Client(), detector: idle.NewDetector(idle.Options{AssumeIdle: true}), mapper: storage.NewPathMapper(nil), registry: registry, procRunner: procgroup.NewRunner()}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ag.Run(ctx) }()
	for i := 0; i < 2; i++ {
		select {
		case <-adapter.started:
		case err := <-done:
			t.Fatalf("worker exited before starting concurrent jobs: %v", err)
		case <-time.After(5 * time.Second):
			cancel()
			close(release)
			t.Fatalf("worker did not start both leases concurrently (polls=%d)", polls.Load())
		}
	}
	if got := adapter.maxActive.Load(); got != 2 {
		t.Fatalf("maximum concurrent adapter executions=%d, want 2", got)
	}
	cancel()
	select {
	case <-done:
		t.Fatal("worker shutdown returned before active job goroutines exited")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker shutdown did not finish after jobs were released")
	}
}
