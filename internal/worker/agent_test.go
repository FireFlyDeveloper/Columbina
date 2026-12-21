package worker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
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

func TestPauseBetweenFinalUploadAndCompleteYieldsWithoutCompleting(t *testing.T) {
	var artifactsCalls atomic.Int32
	var completeCalls atomic.Int32
	var yieldMu sync.Mutex
	var yieldReason string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/artifacts"):
			artifactsCalls.Add(1)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completeCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case strings.HasSuffix(r.URL.Path, "/yield"):
			var req types.YieldRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			yieldMu.Lock()
			yieldReason = req.Reason
			yieldMu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(types.LeaseHeartbeatResponse{Active: true, ExpiresAt: time.Now().Add(30 * time.Second)})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_pause_post_up"
	cfg.CoordinatorURL = srv.URL
	cfg.AssumeIdle = true
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	cfg.Consent.MaxHostRAMPercent = 100
	cfg.Consent.MinFreeDiskMB = 1

	ag := &Agent{
		dataDir:    t.TempDir(),
		cfg:        cfg,
		client:     srv.Client(),
		detector:   idle.NewDetector(idle.Options{AssumeIdle: true}),
		mapper:     storage.NewPathMapper(nil),
		registry:   adapters.NewDefaultRegistry(),
		procRunner: procgroup.NewRunner(),
	}
	ag.beforeCompleteHook = func() {
		ag.triggerPreemption("pause_after_upload")
	}

	job := types.Job{
		ID:          "job_pause_post_up",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "pause-post-up",
		Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 30},
	}
	lease := types.Lease{
		ID:       1,
		JobID:    job.ID,
		WorkerID: cfg.WorkerID,
		State:    types.LeaseActive,
	}

	ag.executeLease(context.Background(), job, lease)

	if artifactsCalls.Load() != 1 {
		t.Fatalf("expected 1 artifact upload call, got %d", artifactsCalls.Load())
	}
	if completeCalls.Load() != 0 {
		t.Fatalf("expected /complete NOT called after post-upload pause, got %d", completeCalls.Load())
	}
	yieldMu.Lock()
	gotReason := yieldReason
	yieldMu.Unlock()
	if gotReason != "pause_after_upload" {
		t.Fatalf("expected yield reason %q, got %q", "pause_after_upload", gotReason)
	}
}

func TestStopHBCancelsInFlightHeartbeatImmediatelyOnFinalize(t *testing.T) {
	hbStarted := make(chan struct{}, 1)
	var hbCanceled atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case hbStarted <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
				hbCanceled.Store(true)
			case <-time.After(10 * time.Second):
			}
		case strings.HasSuffix(r.URL.Path, "/artifacts"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case strings.HasSuffix(r.URL.Path, "/complete"):
			select {
			case <-hbStarted:
			case <-time.After(2 * time.Second):
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_hb_cancel"
	cfg.CoordinatorURL = srv.URL
	cfg.AssumeIdle = true
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	cfg.Consent.MaxHostRAMPercent = 100
	cfg.Consent.MinFreeDiskMB = 1

	ag := &Agent{
		dataDir:    t.TempDir(),
		cfg:        cfg,
		client:     srv.Client(),
		detector:   idle.NewDetector(idle.Options{AssumeIdle: true}),
		mapper:     storage.NewPathMapper(nil),
		registry:   adapters.NewDefaultRegistry(),
		procRunner: procgroup.NewRunner(),
	}
	job := types.Job{
		ID:          "job_hb_cancel",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "hb-cancel",
		Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 1},
	}
	lease := types.Lease{ID: 1, JobID: job.ID, WorkerID: cfg.WorkerID, State: types.LeaseActive}

	start := time.Now()
	ag.executeLease(context.Background(), job, lease)
	elapsed := time.Since(start)
	if elapsed > 3*time.Second {
		t.Fatalf("expected executeLease to abort in-flight heartbeat promptly, took %v", elapsed)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !hbCanceled.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	if !hbCanceled.Load() {
		t.Fatal("expected in-flight /heartbeat request canceled by stopHB()")
	}
}

func TestPauseVsFinalizationMutuallyExclusive(t *testing.T) {
	for iter := 0; iter < 20; iter++ {
		var completeCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/artifacts"):
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"ok":true}`))
			case strings.HasSuffix(r.URL.Path, "/complete"):
				completeCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
			case strings.HasSuffix(r.URL.Path, "/yield"):
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
			case strings.HasSuffix(r.URL.Path, "/heartbeat"):
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(types.LeaseHeartbeatResponse{Active: true, ExpiresAt: time.Now().Add(30 * time.Second)})
			default:
				http.NotFound(w, r)
			}
		}))

		cfg := DefaultConfig()
		cfg.WorkerID = "wrk_mutex"
		cfg.CoordinatorURL = srv.URL
		cfg.AssumeIdle = true
		cfg.Consent.OptedIn = true
		cfg.Consent.MaxHostCPUPercent = 100
		cfg.Consent.MaxHostRAMPercent = 100
		cfg.Consent.MinFreeDiskMB = 1

		ag := &Agent{
			dataDir:    t.TempDir(),
			cfg:        cfg,
			client:     srv.Client(),
			detector:   idle.NewDetector(idle.Options{AssumeIdle: true}),
			mapper:     storage.NewPathMapper(nil),
			registry:   adapters.NewDefaultRegistry(),
			procRunner: procgroup.NewRunner(),
		}
		var wasActive atomic.Bool
		var wasFinalizing atomic.Bool
		var pauseDone sync.WaitGroup
		pauseDone.Add(1)
		ag.beforeCompleteHook = func() {
			go func() {
				defer pauseDone.Done()
				active, fin := ag.triggerPreemption("pause_race")
				if active {
					wasActive.Store(true)
				}
				if fin {
					wasFinalizing.Store(true)
				}
			}()
		}

		job := types.Job{
			ID:          "job_mutex",
			Family:      types.FamilyAI,
			Adapter:     string(types.FamilyAI),
			Name:        "mutex",
			Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
			RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 30},
		}
		lease := types.Lease{ID: 1, JobID: job.ID, WorkerID: cfg.WorkerID, State: types.LeaseActive}
		ag.executeLease(context.Background(), job, lease)
		pauseDone.Wait()
		srv.Close()

		// If pause ran while the job was active and /complete was sent, triggerPreemption must
		// have atomically observed activeFinalizing=true under activeMu.
		if wasActive.Load() && completeCalls.Load() > 0 && !wasFinalizing.Load() {
			t.Fatalf("iter %d: /complete called (%d) without triggerPreemption observing activeFinalizing=true", iter, completeCalls.Load())
		}
	}
}
