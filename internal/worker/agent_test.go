package worker

import (
	"context"
	"encoding/json"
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
