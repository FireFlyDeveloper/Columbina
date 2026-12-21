package worker

import (
	"context"
	"encoding/json"
	"io"
	"net"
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
	"columbina/internal/localipc"
	"columbina/internal/procgroup"
	"columbina/internal/services"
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

func TestPauseAndResumeReportConfigPersistenceError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	// Point dataDir at a regular file so SaveConfig fails with ENOTDIR even when running as root.
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	yieldCh := make(chan struct{})
	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_save_err"
	cfg.CoordinatorURL = srv.URL
	ag := &Agent{
		dataDir:     blocker,
		cfg:         cfg,
		client:      srv.Client(),
		detector:    idle.NewDetector(idle.Options{AssumeIdle: true}),
		activeJobID: "job_active",
		activeYield: yieldCh,
	}

	pauseResp := ag.handleIPC(types.LocalIPCRequest{Action: "pause", Reason: "save_err_test"})
	if pauseResp.OK || !pauseResp.Paused || !strings.Contains(pauseResp.Error, "persist") {
		t.Fatalf("expected pause OK=false Paused=true with persistence error, got %+v", pauseResp)
	}
	select {
	case <-yieldCh:
	default:
		t.Fatal("expected pause to still preempt active job even when SaveConfig fails")
	}

	resumeResp := ag.handleIPC(types.LocalIPCRequest{Action: "resume"})
	if resumeResp.OK || !resumeResp.Paused || !strings.Contains(resumeResp.Error, "persist") {
		t.Fatalf("expected resume fail-closed OK=false Paused=true with persistence error, got %+v", resumeResp)
	}
}

func TestFailedResumeOnActiveWorkerPreservesUnpausedState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	yieldCh := make(chan struct{})
	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_active_resume_err"
	cfg.CoordinatorURL = srv.URL
	cfg.Consent.Paused = false
	ag := &Agent{
		dataDir:     blocker,
		cfg:         cfg,
		client:      srv.Client(),
		detector:    idle.NewDetector(idle.Options{AssumeIdle: true}),
		activeJobID: "job_running",
		activeYield: yieldCh,
	}

	resumeResp := ag.handleIPC(types.LocalIPCRequest{Action: "resume"})
	if resumeResp.OK || resumeResp.Paused || !strings.Contains(resumeResp.Error, "persist") {
		t.Fatalf("expected active failed resume OK=false Paused=false with persistence error, got %+v", resumeResp)
	}
	ag.cfgMu.RLock()
	paused := ag.cfg.Consent.Paused
	ag.cfgMu.RUnlock()
	if paused {
		t.Fatal("expected in-memory Consent.Paused to remain false when active worker resume fails to persist")
	}
	select {
	case <-yieldCh:
		t.Fatal("expected running job not to be preempted on failed redundant resume")
	default:
	}
}

func TestRapidPauseResumeKeepsOptedInServiceRunning(t *testing.T) {
	t.Run("delayed_drain_superseded_by_resume", func(t *testing.T) {
		coordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer coordSrv.Close()

		host := services.NewWorkerServiceHost("wrk_rpr", "echo", 0, 2*time.Second, true)
		if err := host.Start(); err != nil {
			t.Fatal(err)
		}
		defer host.BeginDrain()

		drainEntered := make(chan struct{}, 1)
		releaseDrain := make(chan struct{})
		cfg := DefaultConfig()
		cfg.WorkerID = "wrk_rpr"
		cfg.CoordinatorURL = coordSrv.URL
		ag := &Agent{
			dataDir:  t.TempDir(),
			cfg:      cfg,
			client:   coordSrv.Client(),
			detector: idle.NewDetector(idle.Options{AssumeIdle: true}),
			svcHosts: map[string]*services.WorkerServiceHost{"echo": host},
			beforeDrainHook: func() {
				select {
				case drainEntered <- struct{}{}:
				default:
				}
				<-releaseDrain
			},
		}

		pauseResp := ag.handleIPC(types.LocalIPCRequest{Action: "pause", Reason: "rapid_test"})
		if !pauseResp.OK || !pauseResp.Paused {
			t.Fatalf("unexpected pause resp: %+v", pauseResp)
		}
		select {
		case <-drainEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async drain goroutine to enter beforeDrainHook")
		}

		resumeResp := ag.handleIPC(types.LocalIPCRequest{Action: "resume"})
		if !resumeResp.OK || resumeResp.Paused {
			t.Fatalf("unexpected resume resp: %+v", resumeResp)
		}

		// Release the delayed drain; it must see the superseded epoch and leave the service healthy.
		close(releaseDrain)
		time.Sleep(100 * time.Millisecond)

		reg := host.Registration()
		if reg.HealthStatus != "healthy" || reg.EndpointURL == "" {
			t.Fatalf("expected service to remain healthy after superseded drain, got %+v", reg)
		}
		resp, err := http.Get(reg.EndpointURL + "/healthz")
		if err != nil {
			t.Fatalf("healthz GET failed: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK from /healthz, got %d", resp.StatusCode)
		}
	})

	t.Run("fixed_port_pause_resume_restarts_cleanly", func(t *testing.T) {
		coordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer coordSrv.Close()

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()

		host := services.NewWorkerServiceHost("wrk_rpr_port", "echo", port, 2*time.Second, true)
		if err := host.Start(); err != nil {
			t.Fatal(err)
		}
		defer host.BeginDrain()

		cfg := DefaultConfig()
		cfg.WorkerID = "wrk_rpr_port"
		cfg.CoordinatorURL = coordSrv.URL
		ag := &Agent{
			dataDir:  t.TempDir(),
			cfg:      cfg,
			client:   coordSrv.Client(),
			detector: idle.NewDetector(idle.Options{AssumeIdle: true}),
			svcHosts: map[string]*services.WorkerServiceHost{"echo": host},
		}

		for i := 0; i < 5; i++ {
			if p := ag.handleIPC(types.LocalIPCRequest{Action: "pause", Reason: "rapid"}); !p.OK || !p.Paused {
				t.Fatalf("iter %d pause failed: %+v", i, p)
			}
			if r := ag.handleIPC(types.LocalIPCRequest{Action: "resume"}); !r.OK || r.Paused {
				t.Fatalf("iter %d resume failed: %+v", i, r)
			}
		}
		time.Sleep(100 * time.Millisecond)

		reg := host.Registration()
		if reg.HealthStatus != "healthy" || reg.EndpointURL == "" {
			t.Fatalf("expected service healthy after rapid pause/resume cycles, got %+v", reg)
		}
		resp, err := http.Get(reg.EndpointURL + "/healthz")
		if err != nil {
			t.Fatalf("healthz GET failed: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK from /healthz, got %d", resp.StatusCode)
		}
	})
}

func TestStaleWatcherObservationDoesNotDrainResumedService(t *testing.T) {
	coordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coordSrv.Close()

	host := services.NewWorkerServiceHost("wrk_stale_w", "echo", 0, 2*time.Second, true)
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	defer host.BeginDrain()

	watcherPaused := make(chan struct{}, 1)
	releaseWatcher := make(chan struct{})
	watcherDone := make(chan struct{})
	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_stale_w"
	cfg.CoordinatorURL = coordSrv.URL
	cfg.Consent.Paused = true
	ag := &Agent{
		dataDir:  t.TempDir(),
		cfg:      cfg,
		client:   coordSrv.Client(),
		detector: idle.NewDetector(idle.Options{ThresholdSec: 60, AssumeIdle: true}),
		svcHosts: map[string]*services.WorkerServiceHost{"echo": host},
		beforeWatcherDrainHook: func() {
			select {
			case watcherPaused <- struct{}{}:
			default:
			}
			<-releaseWatcher
		},
	}

	go func() {
		defer close(watcherDone)
		ag.idleWatcherTick(context.Background())
	}()

	select {
	case <-watcherPaused:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for idleWatcherTick to hit beforeWatcherDrainHook")
	}

	// Resume completes AFTER watcher observed paused==true and BEFORE watcher assigns drainEpoch.
	resumeResp := ag.handleIPC(types.LocalIPCRequest{Action: "resume"})
	if !resumeResp.OK || resumeResp.Paused {
		t.Fatalf("unexpected resume resp: %+v", resumeResp)
	}

	close(releaseWatcher)
	select {
	case <-watcherDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for idleWatcherTick to finish")
	}

	reg := host.Registration()
	if reg.HealthStatus != "healthy" || reg.EndpointURL == "" {
		t.Fatalf("expected service to stay healthy after stale watcher observation, got %+v", reg)
	}
	resp, err := http.Get(reg.EndpointURL + "/healthz")
	if err != nil {
		t.Fatalf("healthz GET failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /healthz, got %d", resp.StatusCode)
	}
}

func TestResumeWhileOwnerActiveDoesNotStartServiceUntilIdle(t *testing.T) {
	coordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coordSrv.Close()

	host := services.NewWorkerServiceHost("wrk_active_res", "echo", 0, 2*time.Second, true)
	defer host.BeginDrain()

	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_active_res"
	cfg.CoordinatorURL = coordSrv.URL
	cfg.Consent.Paused = true
	ag := &Agent{
		dataDir:  t.TempDir(),
		cfg:      cfg,
		client:   coordSrv.Client(),
		detector: idle.NewDetector(idle.Options{ThresholdSec: 60, AssumeIdle: true}),
		svcHosts: map[string]*services.WorkerServiceHost{"echo": host},
	}

	ag.detector.ReportActivity("keyboard")
	resumeResp := ag.handleIPC(types.LocalIPCRequest{Action: "resume"})
	if !resumeResp.OK || resumeResp.Paused {
		t.Fatalf("unexpected resume resp: %+v", resumeResp)
	}

	reg := host.Registration()
	if reg.HealthStatus != "stopped" || reg.EndpointURL != "" {
		t.Fatalf("expected service to remain stopped while owner active, got %+v", reg)
	}

	// Once owner transitions back to idle, the next watcher tick starts the opted-in service.
	ag.detector.ReportIdle(120, false, "test")
	ag.idleWatcherTick(context.Background())

	reg2 := host.Registration()
	if reg2.HealthStatus != "healthy" || reg2.EndpointURL == "" {
		t.Fatalf("expected service healthy after transitioning back to idle, got %+v", reg2)
	}
	resp, err := http.Get(reg2.EndpointURL + "/healthz")
	if err != nil {
		t.Fatalf("healthz GET failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /healthz, got %d", resp.StatusCode)
	}
}

func TestIneligibleStartDoesNotCancelPendingDrain(t *testing.T) {
	coordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coordSrv.Close()

	hostA := services.NewWorkerServiceHost("wrk_inelig", "echoA", 0, 2*time.Second, true)
	hostB := services.NewWorkerServiceHost("wrk_inelig", "echoB", 0, 2*time.Second, true)
	if err := hostA.Start(); err != nil {
		t.Fatal(err)
	}
	if err := hostB.Start(); err != nil {
		t.Fatal(err)
	}
	defer services.DrainHostsConcurrently(hostA, hostB)

	endA := hostA.Registration().EndpointURL
	endB := hostB.Registration().EndpointURL

	drainEntered := make(chan struct{}, 1)
	releaseDrain := make(chan struct{})
	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_inelig"
	cfg.CoordinatorURL = coordSrv.URL
	ag := &Agent{
		dataDir:  t.TempDir(),
		cfg:      cfg,
		client:   coordSrv.Client(),
		detector: idle.NewDetector(idle.Options{ThresholdSec: 60, AssumeIdle: true}),
		svcHosts: map[string]*services.WorkerServiceHost{"echoA": hostA, "echoB": hostB},
		beforeDrainHook: func() {
			select {
			case drainEntered <- struct{}{}:
			default:
			}
			<-releaseDrain
		},
	}

	pauseResp := ag.handleIPC(types.LocalIPCRequest{Action: "pause", Reason: "inelig_start_test"})
	if !pauseResp.OK || !pauseResp.Paused {
		t.Fatalf("unexpected pause resp: %+v", pauseResp)
	}
	select {
	case <-drainEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async drain to enter beforeDrainHook")
	}

	// An ineligible start attempt while paused MUST NOT cancel the pending drain — it drains immediately.
	ag.startEnabledServicesIfIdle(context.Background())
	close(releaseDrain)

	for name, ep := range map[string]string{"echoA": endA, "echoB": endB} {
		h := ag.svcHosts[name]
		if got := h.Registration().HealthStatus; got == "healthy" {
			t.Fatalf("expected %s drained after ineligible start attempt, got %q", name, got)
		}
		if resp, err := http.Get(ep + "/healthz"); err == nil {
			code := resp.StatusCode
			resp.Body.Close()
			if code == http.StatusOK {
				t.Fatalf("expected %s /healthz not to return 200 OK after pause", name)
			}
		}
	}
}

func TestDelayedAsyncReconcileDoesNotRestartServiceAfterShutdown(t *testing.T) {
	coordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coordSrv.Close()

	host := services.NewWorkerServiceHost("wrk_sd_race", "echo", 0, 2*time.Second, true)
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	endpoint := host.Registration().EndpointURL

	drainEntered := make(chan struct{}, 1)
	releaseDrain := make(chan struct{})
	var blockOnce sync.Once
	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_sd_race"
	cfg.CoordinatorURL = coordSrv.URL
	ag := &Agent{
		dataDir:  t.TempDir(),
		cfg:      cfg,
		client:   coordSrv.Client(),
		detector: idle.NewDetector(idle.Options{ThresholdSec: 60, AssumeIdle: true}),
		svcHosts: map[string]*services.WorkerServiceHost{"echo": host},
		beforeDrainHook: func() {
			blockOnce.Do(func() {
				drainEntered <- struct{}{}
				<-releaseDrain
			})
		},
	}

	if p := ag.handleIPC(types.LocalIPCRequest{Action: "pause", Reason: "sd_test"}); !p.OK || !p.Paused {
		t.Fatalf("unexpected pause resp: %+v", p)
	}
	select {
	case <-drainEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async reconcile to enter beforeDrainHook")
	}

	// Resume leaves the worker unpaused and idle/eligible before shutdown happens.
	if r := ag.handleIPC(types.LocalIPCRequest{Action: "resume"}); !r.OK || r.Paused {
		t.Fatalf("unexpected resume resp: %+v", r)
	}

	// Shutdown sets shuttingDown=true and drains all opted-in services.
	ag.drainAllServices()

	// Release the delayed async reconcile and wait for all tracked async service goroutines.
	close(releaseDrain)
	ag.svcWG.Wait()

	if got := host.Registration().HealthStatus; got == "healthy" {
		t.Fatalf("expected service to stay stopped after delayed reconcile post-shutdown, got %q", got)
	}
	if resp, err := http.Get(endpoint + "/healthz"); err == nil {
		code := resp.StatusCode
		resp.Body.Close()
		if code == http.StatusOK {
			t.Fatal("expected /healthz not to return 200 OK after shutdown")
		}
	}

	// Direct start attempt after shutdown must also be rejected.
	ag.startEnabledServicesIfIdle(context.Background())
	if got := host.Registration().HealthStatus; got == "healthy" {
		t.Fatalf("expected service to stay stopped on direct start post-shutdown, got %q", got)
	}
}

func TestShutdownDrainsAcceptedIPCAndRejectsMutatingRequests(t *testing.T) {
	coordSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coordSrv.Close()

	dataDir := t.TempDir()
	host := services.NewWorkerServiceHost("wrk_ipc_sd", "echo", 0, 2*time.Second, true)
	cfg := DefaultConfig()
	cfg.WorkerID = "wrk_ipc_sd"
	cfg.CoordinatorURL = coordSrv.URL
	cfg.HeartbeatIntervalSec = 60
	cfg.IPCAddr = localipc.DefaultAddress(dataDir)
	ag := &Agent{
		dataDir:  dataDir,
		cfg:      cfg,
		client:   coordSrv.Client(),
		detector: idle.NewDetector(idle.Options{ThresholdSec: 60, AssumeIdle: true}),
		svcHosts: map[string]*services.WorkerServiceHost{"echo": host},
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()

	// Wait until IPC listener is ready.
	readyDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(readyDeadline) {
		if resp, err := localipc.Send(context.Background(), cfg.IPCAddr, types.LocalIPCRequest{Action: "status"}); err == nil && resp.OK {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Send pause/status concurrently with shutdown cancellation.
	var ipcWG sync.WaitGroup
	ipcWG.Add(1)
	go func() {
		defer ipcWG.Done()
		_, _ = localipc.Send(context.Background(), cfg.IPCAddr, types.LocalIPCRequest{Action: "pause", Reason: "overlap_sd"})
	}()
	time.Sleep(5 * time.Millisecond)
	cancel()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Agent.Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Agent.Run shutdown")
	}
	ipcWG.Wait()

	// After shutdown, mutating IPC actions must be rejected while status remains readable.
	if resp := ag.handleIPC(types.LocalIPCRequest{Action: "resume"}); resp.OK || !strings.Contains(resp.Error, "shutting down") {
		t.Fatalf("expected mutating IPC rejected during/after shutdown, got %+v", resp)
	}
	if resp := ag.handleIPC(types.LocalIPCRequest{Action: "status"}); !resp.OK {
		t.Fatalf("expected status IPC still readable after shutdown, got %+v", resp)
	}
	if got := host.Registration().HealthStatus; got == "healthy" {
		t.Fatalf("expected service drained after shutdown, got %q", got)
	}
}

func TestPauseInterruptsInFlightCompleteRetryAttempt(t *testing.T) {
	retryStarted := make(chan struct{}, 1)
	var retryCanceled atomic.Bool
	var compCalls atomic.Int32
	var yieldCalled atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/artifacts"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case strings.HasSuffix(r.URL.Path, "/complete"):
			n := compCalls.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			if n == 1 {
				http.Error(w, "temporary error", http.StatusServiceUnavailable)
				return
			}
			select {
			case retryStarted <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
				retryCanceled.Store(true)
			case <-time.After(10 * time.Second):
			}
		case strings.HasSuffix(r.URL.Path, "/yield"):
			yieldCalled.Store(true)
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
	cfg.WorkerID = "wrk_retry_cancel"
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
	ag.SetCompleteRetryPolicy([]time.Duration{20 * time.Millisecond}, 5*time.Second)

	job := types.Job{
		ID:          "job_retry_cancel",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "retry-cancel",
		Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 10},
	}
	lease := types.Lease{ID: 1, JobID: job.ID, WorkerID: cfg.WorkerID, State: types.LeaseActive}

	done := make(chan struct{})
	go func() {
		defer close(done)
		ag.executeLease(context.Background(), job, lease)
	}()

	select {
	case <-retryStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for retry /complete attempt to start")
	}

	start := time.Now()
	ag.triggerPreemption("pause_retry")
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("expected retry /complete canceled promptly on pause")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("retry cancel took too long: %v", time.Since(start))
	}
	if !retryCanceled.Load() {
		t.Fatal("expected server context canceled on /complete retry")
	}
	if !yieldCalled.Load() {
		t.Fatal("expected /yield reported after canceling /complete retry")
	}
}

func TestPauseVsFinalizationBothOrderings(t *testing.T) {
	t.Run("pause_wins_before_finalizing", func(t *testing.T) {
		var completeCalls atomic.Int32
		var yieldCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/artifacts"):
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"ok":true}`))
			case strings.HasSuffix(r.URL.Path, "/complete"):
				completeCalls.Add(1)
				w.WriteHeader(http.StatusOK)
			case strings.HasSuffix(r.URL.Path, "/yield"):
				yieldCalls.Add(1)
				w.WriteHeader(http.StatusOK)
			case strings.HasSuffix(r.URL.Path, "/heartbeat"):
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(types.LeaseHeartbeatResponse{Active: true, ExpiresAt: time.Now().Add(30 * time.Second)})
			}
		}))
		defer srv.Close()

		cfg := DefaultConfig()
		cfg.WorkerID = "wrk_ord_1"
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
		var wasActive, wasFinalizing bool
		ag.beforeCompleteHook = func() {
			wasActive, wasFinalizing = ag.triggerPreemption("pause_first")
		}
		job := types.Job{ID: "job_ord_1", Family: types.FamilyAI, Adapter: string(types.FamilyAI), Spec: json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, LeaseDurationSec: 30}}
		ag.executeLease(context.Background(), job, types.Lease{ID: 1, JobID: job.ID, WorkerID: cfg.WorkerID, State: types.LeaseActive})
		if !wasActive || wasFinalizing || completeCalls.Load() != 0 || yieldCalls.Load() != 1 {
			t.Fatalf("expected pause-first ordering: active=%v fin=%v comp=%d yield=%d", wasActive, wasFinalizing, completeCalls.Load(), yieldCalls.Load())
		}
	})

	t.Run("finalizing_wins_before_pause", func(t *testing.T) {
		inComplete := make(chan struct{}, 1)
		release := make(chan struct{})
		var completeCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/artifacts"):
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"ok":true}`))
			case strings.HasSuffix(r.URL.Path, "/complete"):
				completeCalls.Add(1)
				select {
				case inComplete <- struct{}{}:
				default:
				}
				<-release
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
			case strings.HasSuffix(r.URL.Path, "/heartbeat"):
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(types.LeaseHeartbeatResponse{Active: true, ExpiresAt: time.Now().Add(30 * time.Second)})
			}
		}))
		defer srv.Close()

		cfg := DefaultConfig()
		cfg.WorkerID = "wrk_ord_2"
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
		job := types.Job{ID: "job_ord_2", Family: types.FamilyAI, Adapter: string(types.FamilyAI), Spec: json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, LeaseDurationSec: 30}}
		done := make(chan struct{})
		go func() {
			defer close(done)
			ag.executeLease(context.Background(), job, types.Lease{ID: 1, JobID: job.ID, WorkerID: cfg.WorkerID, State: types.LeaseActive})
		}()
		select {
		case <-inComplete:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for /complete")
		}
		wasActive, wasFinalizing := ag.triggerPreemption("pause_second")
		close(release)
		<-done
		if !wasActive || !wasFinalizing || completeCalls.Load() != 1 {
			t.Fatalf("expected finalizing-first ordering: active=%v fin=%v comp=%d", wasActive, wasFinalizing, completeCalls.Load())
		}
	})
}
