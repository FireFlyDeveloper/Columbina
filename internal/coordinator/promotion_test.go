package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"columbina/internal/localipc"
	"columbina/internal/pki"
	"columbina/internal/storage"
	"columbina/internal/types"
	"columbina/internal/worker"
)

func TestStartupRecoveryFinalizesPromotedAndPendingJobs(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("rec-w", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_rec", Name: "rec", OS: "linux", Arch: "amd64", CertSerial: "rec1", CertPEM: "pem"}, now)

	// Case 1: BeginPromotion committed + PromoteRecoverable ran, crash before FinalizePromotion.
	job1 := &types.Job{ID: "job_rec_promoted", Family: types.FamilyCIDev, Name: "rec1", Spec: json.RawMessage(`{"command":["echo","1"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job1, now)
	l1, _, _ := srv.Store().ClaimNextLease("wrk_rec", func(j *types.Job) bool { return j.ID == job1.ID }, now)
	staging1 := storage.StagingDir(dataDir, job1.ID, l1.ID)
	_ = os.MkdirAll(staging1, 0o755)
	_ = os.WriteFile(filepath.Join(staging1, "out.txt"), []byte("done-1"), 0o644)
	m1, err := storage.BuildManifest(job1.ID, l1.ID, staging1, "small_http", "", "")
	if err != nil {
		t.Fatal(err)
	}
	dest1 := filepath.Join(dataDir, "artifacts", job1.ID)
	if _, err := srv.Store().BeginPromotion(l1.ID, "wrk_rec", m1, dest1, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := storage.PromoteRecoverable(staging1, dest1, m1); err != nil {
		t.Fatal(err)
	}

	// Case 2: BeginPromotion committed, crash BEFORE PromoteRecoverable ran (only staging exists).
	job2 := &types.Job{ID: "job_rec_staged", Family: types.FamilyCIDev, Name: "rec2", Spec: json.RawMessage(`{"command":["echo","2"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job2, now)
	l2, _, _ := srv.Store().ClaimNextLease("wrk_rec", func(j *types.Job) bool { return j.ID == job2.ID }, now)
	staging2 := storage.StagingDir(dataDir, job2.ID, l2.ID)
	_ = os.MkdirAll(staging2, 0o755)
	_ = os.WriteFile(filepath.Join(staging2, "out.txt"), []byte("done-2"), 0o644)
	m2, err := storage.BuildManifest(job2.ID, l2.ID, staging2, "small_http", "", "")
	if err != nil {
		t.Fatal(err)
	}
	dest2 := filepath.Join(dataDir, "artifacts", job2.ID)
	if _, err := srv.Store().BeginPromotion(l2.ID, "wrk_rec", m2, dest2, nil, now); err != nil {
		t.Fatal(err)
	}

	// Case 3: BeginPromotion committed, crash with NO marker and NO staging -> abort & requeue.
	job3 := &types.Job{ID: "job_rec_missing", Family: types.FamilyCIDev, Name: "rec3", Spec: json.RawMessage(`{"command":["echo","3"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job3, now)
	l3, _, _ := srv.Store().ClaimNextLease("wrk_rec", func(j *types.Job) bool { return j.ID == job3.ID }, now)
	dest3 := filepath.Join(dataDir, "artifacts", job3.ID)
	m3 := &types.OutputManifest{JobID: job3.ID, LeaseID: l3.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "missing.txt", Kind: "small_http", RelPath: "missing.txt", SizeBytes: 5, SHA256: "deadbeef"}}}
	if _, err := srv.Store().BeginPromotion(l3.ID, "wrk_rec", m3, dest3, nil, now); err != nil {
		t.Fatal(err)
	}

	// Restart coordinator and verify startup recovery reconciles all three cases cleanly.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()
	waitForStartupRecovery(t, srv2)
	waitForStartupCleanup(t, srv2)
	waitForCleanupDone(t, srv2)

	j1, _ := srv2.Store().GetJob(job1.ID)
	if j1.Status != types.JobCompleted {
		t.Fatalf("expected job1 completed after recovery, got %s err=%s", j1.Status, j1.ErrorMessage)
	}
	j2, _ := srv2.Store().GetJob(job2.ID)
	if j2.Status != types.JobCompleted {
		t.Fatalf("expected job2 completed after recovery, got %s err=%s", j2.Status, j2.ErrorMessage)
	}
	got2, err := os.ReadFile(filepath.Join(dest2, "out.txt"))
	if err != nil || string(got2) != "done-2" {
		t.Fatalf("expected job2 promoted output, got %q err=%v", string(got2), err)
	}
	j3, _ := srv2.Store().GetJob(job3.ID)
	if j3.Status != types.JobQueued {
		t.Fatalf("expected job3 requeued after missing staging abort, got %s err=%s", j3.Status, j3.ErrorMessage)
	}
	// Ensure staging dirs cleaned up for finalized jobs.
	if _, err := os.Stat(staging1); !os.IsNotExist(err) {
		t.Fatalf("expected staging1 cleaned after recovery, err=%v", err)
	}
	if _, err := os.Stat(staging2); !os.IsNotExist(err) {
		t.Fatalf("expected staging2 cleaned after recovery, err=%v", err)
	}
	// Sanity check cancel returns error on completed job.
	resp, err := http.Post("http://"+srv2.AdminAddr()+"/api/v1/jobs/"+job1.ID+"/cancel", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		t.Fatal("expected cancel on recovered completed job to fail")
	}
}

func TestWorkerRenewsLeaseDuringSlowArtifactUpload(t *testing.T) {
	srv, err := New(Config{
		DataDir:             filepath.Join(t.TempDir(), "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       150 * time.Millisecond,
		HealthCheckInterval: 500 * time.Millisecond,
		StaleWorkerAfter:    15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	var inUpload atomic.Bool
	var hbDuringUpload atomic.Int32
	baseHandler := srv.mtlsSrv.Handler
	srv.mtlsSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/artifacts") {
			inUpload.Store(true)
			time.Sleep(3600 * time.Millisecond)
			inUpload.Store(false)
		} else if inUpload.Load() && strings.HasSuffix(r.URL.Path, "/heartbeat") {
			hbDuringUpload.Add(1)
		}
		baseHandler.ServeHTTP(w, r)
	})

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"slow-up","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	cfg := worker.DefaultConfig()
	cfg.WorkerName = "slow-up"
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 100
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ag, err := worker.NewAgent(wDir, paired)
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan error, 1)
	go func() { wDone <- ag.Run(wCtx) }()
	defer func() {
		wCancel()
		select {
		case <-wDone:
		case <-time.After(3 * time.Second):
		}
	}()

	// Submit a job with a 3s lease while the artifact upload takes 3.6s.
	job := &types.Job{
		ID:          "job_slow_upload",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "slow-upload",
		Spec:        json.RawMessage(`{"batch_items":["x"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 3},
	}
	if err := srv.Store().CreateJob(job, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	detail := waitForJobTerminal(t, srv, job.ID, 12*time.Second)
	if detail.Job.Status != types.JobCompleted {
		t.Fatalf("expected completed despite slow upload exceeding initial lease, got status=%s err=%s", detail.Job.Status, detail.Job.ErrorMessage)
	}
	if hbDuringUpload.Load() < 1 {
		t.Fatalf("expected at least 1 lease heartbeat during slow upload, got %d", hbDuringUpload.Load())
	}
}

func TestCompleteRetryIdempotentForPromotingAndCompletedLease(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "coord")
	srv, err := New(Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"retry-w","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, worker.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	caPEM, _ := os.ReadFile(paired.CACertPath)
	certPEM, _ := os.ReadFile(paired.ClientCertPath)
	keyPEM, _ := os.ReadFile(paired.ClientKeyPath)
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}

	now := time.Now().UTC()
	job := &types.Job{ID: "job_retry_comp", Family: types.FamilyCIDev, Name: "retry", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	lease, _, err := srv.Store().ClaimNextLease(paired.WorkerID, func(j *types.Job) bool { return j.ID == job.ID }, now)
	if err != nil || lease == nil {
		t.Fatalf("ClaimNextLease: %v", err)
	}
	staging := storage.StagingDir(dataDir, job.ID, lease.ID)
	_ = os.MkdirAll(staging, 0o755)
	_ = os.WriteFile(filepath.Join(staging, "out.txt"), []byte("retry-ok"), 0o644)
	manifest, err := storage.BuildManifest(job.ID, lease.ID, staging, "small_http", "", "")
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(dataDir, "artifacts", job.ID)
	// Put lease into LeasePromoting before calling HTTP /complete.
	if _, err := srv.Store().BeginPromotion(lease.ID, paired.WorkerID, manifest, dest, nil, now); err != nil {
		t.Fatal(err)
	}

	compURL := fmt.Sprintf("https://%s/api/v1/worker/leases/%d/complete", srv.MTLSAddr(), lease.ID)
	body, _ := json.Marshal(types.CompleteRequest{Manifest: manifest})

	resp1, err := cli.Post(compURL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 retrying LeasePromoting completion, got %d", resp1.StatusCode)
	}

	// Retry again after completion (already LeaseCompleted/JobCompleted) -> still 200 OK.
	resp2, err := cli.Post(compURL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 retrying already-completed lease, got %d", resp2.StatusCode)
	}

	j, _ := srv.Store().GetJob(job.ID)
	if j.Status != types.JobCompleted {
		t.Fatalf("expected completed, got %s", j.Status)
	}
}

func TestRecoveryDoesNotAbortAfterPromotionSucceeded(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "coord")
	srv, err := New(Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("rec-fail", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_rf", Name: "rf", OS: "linux", Arch: "amd64", CertSerial: "rf1", CertPEM: "pem"}, now)

	job := &types.Job{ID: "job_rf", Family: types.FamilyCIDev, Name: "rf", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	lease, _, _ := srv.Store().ClaimNextLease("wrk_rf", func(j *types.Job) bool { return j.ID == job.ID }, now)
	staging := storage.StagingDir(dataDir, job.ID, lease.ID)
	_ = os.MkdirAll(staging, 0o755)
	_ = os.WriteFile(filepath.Join(staging, "out.txt"), []byte("final-data"), 0o644)
	manifest, err := storage.BuildManifest(job.ID, lease.ID, staging, "small_http", "", "")
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(dataDir, "artifacts", job.ID)
	if _, err := srv.Store().BeginPromotion(lease.ID, "wrk_rf", manifest, dest, nil, now); err != nil {
		t.Fatal(err)
	}

	// Inject DB finalization failure right after PromoteRecoverable publishes outputs.
	srv.finalizePromotionHook = func(int64) error {
		return errors.New("injected finalize failure")
	}
	srv.reconcilePendingPromotions()

	// Job MUST stay JobPromoting (never aborted/requeued after output is published).
	jMid, _ := srv.Store().GetJob(job.ID)
	if jMid.Status != types.JobPromoting {
		t.Fatalf("expected job to stay promoting after publish+finalize error, got %s err=%s", jMid.Status, jMid.ErrorMessage)
	}
	if _, _, ok := storage.ReadPromotionMarker(dest); !ok {
		t.Fatal("expected promotion marker present on disk")
	}

	// Clear injected error and re-run reconcile -> job finalizes cleanly as JobCompleted.
	srv.finalizePromotionHook = nil
	srv.reconcilePendingPromotions()
	jDone, _ := srv.Store().GetJob(job.ID)
	if jDone.Status != types.JobCompleted {
		t.Fatalf("expected job completed on subsequent reconcile, got %s err=%s", jDone.Status, jDone.ErrorMessage)
	}
}

func TestCompleteRejectsLeaseExpiredDuringVerifyOrLockWait(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "coord")
	srv, err := New(Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"exp-w","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, worker.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	caPEM, _ := os.ReadFile(paired.CACertPath)
	certPEM, _ := os.ReadFile(paired.ClientCertPath)
	keyPEM, _ := os.ReadFile(paired.ClientKeyPath)
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}

	now := time.Now().UTC()
	job := &types.Job{
		ID:          "job_exp_before_begin",
		Family:      types.FamilyCIDev,
		Name:        "exp-begin",
		Spec:        json.RawMessage(`{"command":["echo","ok"]}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 1},
	}
	_ = srv.Store().CreateJob(job, now)
	lease, _, err := srv.Store().ClaimNextLease(paired.WorkerID, func(j *types.Job) bool { return j.ID == job.ID }, now)
	if err != nil || lease == nil {
		t.Fatalf("ClaimNextLease: %v", err)
	}
	staging := storage.StagingDir(dataDir, job.ID, lease.ID)
	_ = os.MkdirAll(staging, 0o755)
	_ = os.WriteFile(filepath.Join(staging, "out.txt"), []byte("late-data"), 0o644)
	manifest, err := storage.BuildManifest(job.ID, lease.ID, staging, "small_http", "", "")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate lock wait / manifest verification taking longer than the 1s lease.
	srv.beforeBeginPromotionHook = func(int64) {
		time.Sleep(1200 * time.Millisecond)
	}

	compURL := fmt.Sprintf("https://%s/api/v1/worker/leases/%d/complete", srv.MTLSAddr(), lease.ID)
	body, _ := json.Marshal(types.CompleteRequest{Manifest: manifest})
	resp, err := cli.Post(compURL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict when lease expires before BeginPromotion, got %d", resp.StatusCode)
	}
	dest := filepath.Join(dataDir, "artifacts", job.ID)
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatalf("expected destination untouched when lease expired, err=%v", err)
	}
}

func TestCompletePromotingRetryRejectsConflictingManifestAndCleansCheckpoints(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	shareRoot := filepath.Join(base, "share")
	if err := os.MkdirAll(shareRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		SharedMounts:        map[string]string{"media": shareRoot},
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"bind-w","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, worker.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	caPEM, _ := os.ReadFile(paired.CACertPath)
	certPEM, _ := os.ReadFile(paired.ClientCertPath)
	keyPEM, _ := os.ReadFile(paired.ClientKeyPath)
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}

	now := time.Now().UTC()
	job := &types.Job{
		ID:          "job_bind_shared",
		Family:      types.FamilyMedia,
		Name:        "bind-shared",
		Spec:        json.RawMessage(`{"input_share_path":"share://media/in.bin","output_share_path":"share://media/out"}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30},
	}
	_ = srv.Store().CreateJob(job, now)
	lease, _, err := srv.Store().ClaimNextLease(paired.WorkerID, func(j *types.Job) bool { return j.ID == job.ID }, now)
	if err != nil || lease == nil {
		t.Fatalf("ClaimNextLease: %v", err)
	}

	stagingRel := fmt.Sprintf(".staging/%s_%d", job.ID, lease.ID)
	stagingLogical := "share://media/" + stagingRel
	stagingLocal := filepath.Join(shareRoot, filepath.FromSlash(stagingRel))
	if err := os.MkdirAll(stagingLocal, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(stagingLocal, "video.bin"), []byte("good-video"), 0o644)
	dest := filepath.Join(shareRoot, "out")
	manifest, err := storage.BuildManifest(job.ID, lease.ID, stagingLocal, "shared_storage", stagingLogical, dest)
	if err != nil {
		t.Fatal(err)
	}

	// Create a dummy checkpoint file that the Coordinator (not the worker) must clean up after finalize.
	ckptDir := filepath.Join(shareRoot, ".checkpoints", job.ID)
	if err := os.MkdirAll(ckptDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(ckptDir, fmt.Sprintf("lease_%d_video.bin.part", lease.ID)), []byte("partial"), 0o644)

	if _, err := srv.Store().BeginPromotion(lease.ID, paired.WorkerID, manifest, dest, nil, now); err != nil {
		t.Fatal(err)
	}

	compURL := fmt.Sprintf("https://%s/api/v1/worker/leases/%d/complete", srv.MTLSAddr(), lease.ID)

	// 1. Conflicting SHA-256 -> 409 Conflict.
	badHash := *manifest
	badHash.Entries = append([]types.ArtifactEntry(nil), manifest.Entries...)
	badHash.Entries[0].SHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
	badBody, _ := json.Marshal(types.CompleteRequest{Manifest: &badHash})
	respBadHash, err := cli.Post(compURL, "application/json", bytes.NewReader(badBody))
	if err != nil {
		t.Fatal(err)
	}
	respBadHash.Body.Close()
	if respBadHash.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for mismatched manifest hash, got %d", respBadHash.StatusCode)
	}

	// 2. Conflicting DestinationDir -> 409 Conflict.
	badDest := *manifest
	badDest.DestinationDir = filepath.Join(shareRoot, "other-out")
	badDestBody, _ := json.Marshal(types.CompleteRequest{Manifest: &badDest})
	respBadDest, err := cli.Post(compURL, "application/json", bytes.NewReader(badDestBody))
	if err != nil {
		t.Fatal(err)
	}
	respBadDest.Body.Close()
	if respBadDest.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for mismatched destination dir, got %d", respBadDest.StatusCode)
	}

	// 3. Matching manifest -> 200 OK, completed, and .checkpoints/<jobID> removed by Coordinator.
	goodBody, _ := json.Marshal(types.CompleteRequest{Manifest: manifest})
	respOK, err := cli.Post(compURL, "application/json", bytes.NewReader(goodBody))
	if err != nil {
		t.Fatal(err)
	}
	respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for matching manifest retry, got %d", respOK.StatusCode)
	}
	j, _ := srv.Store().GetJob(job.ID)
	if j.Status != types.JobCompleted {
		t.Fatalf("expected JobCompleted, got %s", j.Status)
	}
	waitForCleanupDone(t, srv)
	if _, err := os.Stat(ckptDir); !os.IsNotExist(err) {
		t.Fatalf("expected Coordinator to clean up checkpoints dir %s, err=%v", ckptDir, err)
	}
}

func TestWorkerRetriesTransientCompleteErrors(t *testing.T) {
	srv, err := New(Config{
		DataDir:             filepath.Join(t.TempDir(), "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       200 * time.Millisecond,
		HealthCheckInterval: time.Second,
		StaleWorkerAfter:    15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	var compCalls atomic.Int32
	baseHandler := srv.mtlsSrv.Handler
	srv.mtlsSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/complete") {
			n := compCalls.Add(1)
			if n <= 2 {
				http.Error(w, "temporary unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		baseHandler.ServeHTTP(w, r)
	})

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"retry-comp-w","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	cfg := worker.DefaultConfig()
	cfg.WorkerName = "retry-comp-w"
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 100
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ag, err := worker.NewAgent(wDir, paired)
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan error, 1)
	go func() { wDone <- ag.Run(wCtx) }()
	defer func() {
		wCancel()
		select {
		case <-wDone:
		case <-time.After(3 * time.Second):
		}
	}()

	job := &types.Job{
		ID:          "job_retry_transient_complete",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "retry-transient",
		Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 3},
	}
	if err := srv.Store().CreateJob(job, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	detail := waitForJobTerminal(t, srv, job.ID, 12*time.Second)
	if detail.Job.Status != types.JobCompleted {
		t.Fatalf("expected job completed after transient /complete failures, got status=%s err=%s", detail.Job.Status, detail.Job.ErrorMessage)
	}
	if detail.Job.AttemptCount != 1 {
		t.Fatalf("expected single attempt, got %d", detail.Job.AttemptCount)
	}
	if compCalls.Load() != 3 {
		t.Fatalf("expected 3 /complete attempts (2 transient 503s + 1 success), got %d", compCalls.Load())
	}
}

func TestWorkerRetriesExtendedCompleteOutage(t *testing.T) {
	srv, err := New(Config{
		DataDir:             filepath.Join(t.TempDir(), "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       200 * time.Millisecond,
		HealthCheckInterval: time.Second,
		StaleWorkerAfter:    15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	var compCalls atomic.Int32
	baseHandler := srv.mtlsSrv.Handler
	srv.mtlsSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/complete") {
			n := compCalls.Add(1)
			if n <= 8 {
				http.Error(w, "temporary restart", http.StatusServiceUnavailable)
				return
			}
		}
		baseHandler.ServeHTTP(w, r)
	})

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"ext-retry-w","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	cfg := worker.DefaultConfig()
	cfg.WorkerName = "ext-retry-w"
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 100
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ag, err := worker.NewAgent(wDir, paired)
	if err != nil {
		t.Fatal(err)
	}
	ag.SetCompleteRetryPolicy([]time.Duration{50 * time.Millisecond, 100 * time.Millisecond}, 5*time.Second)
	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan error, 1)
	go func() { wDone <- ag.Run(wCtx) }()
	defer func() {
		wCancel()
		select {
		case <-wDone:
		case <-time.After(3 * time.Second):
		}
	}()

	job := &types.Job{
		ID:          "job_ext_retry_complete",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "ext-retry",
		Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 3},
	}
	if err := srv.Store().CreateJob(job, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	detail := waitForJobTerminal(t, srv, job.ID, 12*time.Second)
	if detail.Job.Status != types.JobCompleted {
		t.Fatalf("expected job completed after 8 transient 503s, got status=%s err=%s", detail.Job.Status, detail.Job.ErrorMessage)
	}
	if detail.Job.AttemptCount != 1 {
		t.Fatalf("expected single attempt, got %d", detail.Job.AttemptCount)
	}
	if compCalls.Load() != 9 {
		t.Fatalf("expected 9 /complete calls, got %d", compCalls.Load())
	}
}

func TestStartupRecoveryCleansPostCommitBackupsAndAbortedNewFiles(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("rec-j", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_rj", Name: "rj", OS: "linux", Arch: "amd64", CertSerial: "rj1", CertPEM: "pem"}, now)

	// Case A: marker present + leftover backup and journal -> recovery finalizes and removes backups/journal.
	jobA := &types.Job{ID: "job_rj_committed", Family: types.FamilyCIDev, Name: "rja", Spec: json.RawMessage(`{"command":["echo","a"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(jobA, now)
	lA, _, _ := srv.Store().ClaimNextLease("wrk_rj", func(j *types.Job) bool { return j.ID == jobA.ID }, now)
	stagingA := storage.StagingDir(dataDir, jobA.ID, lA.ID)
	_ = os.MkdirAll(stagingA, 0o755)
	_ = os.WriteFile(filepath.Join(stagingA, "a.txt"), []byte("new-a"), 0o644)
	destA := filepath.Join(dataDir, "artifacts", jobA.ID)
	_ = os.MkdirAll(destA, 0o755)
	_ = os.WriteFile(filepath.Join(destA, "a.txt"), []byte("new-a"), 0o644)
	bakA := fmt.Sprintf("a.txt.columbina_bak_%d_tokA", lA.ID)
	stageA := fmt.Sprintf("a.txt.columbina_stage_%d_tokA", lA.ID)
	_ = os.WriteFile(filepath.Join(destA, bakA), []byte("old-a"), 0o644)
	_ = os.WriteFile(storage.PromotionJournalPath(destA, lA.ID), []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokA","entries":[{"rel_path":"a.txt","existed":true,"stage_rel":"%s","backup_rel":"%s"}]}`, jobA.ID, lA.ID, stageA, bakA)), 0o644)
	_ = os.WriteFile(filepath.Join(destA, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", jobA.ID, lA.ID)), 0o644)
	mA, err := storage.BuildManifest(jobA.ID, lA.ID, stagingA, "small_http", "", destA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Store().BeginPromotion(lA.ID, "wrk_rj", mA, destA, nil, now); err != nil {
		t.Fatal(err)
	}

	// Case B: no marker, missing staging, pre-existing a.txt backed up, new aa_new.txt stranded -> abort restores a.txt and deletes aa_new.txt.
	jobB := &types.Job{ID: "job_rj_aborted", Family: types.FamilyCIDev, Name: "rjb", Spec: json.RawMessage(`{"command":["echo","b"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(jobB, now)
	lB, _, _ := srv.Store().ClaimNextLease("wrk_rj", func(j *types.Job) bool { return j.ID == jobB.ID }, now)
	destB := filepath.Join(dataDir, "artifacts", jobB.ID)
	_ = os.MkdirAll(destB, 0o755)
	_ = os.WriteFile(filepath.Join(destB, "a.txt"), []byte("partial-new-a"), 0o644)
	bakB := fmt.Sprintf("a.txt.columbina_bak_%d_tokB", lB.ID)
	stageB1 := fmt.Sprintf("a.txt.columbina_stage_%d_tokB", lB.ID)
	stageB2 := fmt.Sprintf("aa_new.txt.columbina_stage_%d_tokB", lB.ID)
	_ = os.WriteFile(filepath.Join(destB, bakB), []byte("orig-a"), 0o644)
	_ = os.WriteFile(filepath.Join(destB, "aa_new.txt"), []byte("stranded-new"), 0o644)
	_ = os.WriteFile(filepath.Join(destB, "keep.txt"), []byte("keep-me"), 0o644)
	_ = os.WriteFile(storage.PromotionJournalPath(destB, lB.ID), []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokB","entries":[{"rel_path":"a.txt","existed":true,"stage_rel":"%s","backup_rel":"%s"},{"rel_path":"aa_new.txt","existed":false,"stage_rel":"%s"}]}`, jobB.ID, lB.ID, stageB1, bakB, stageB2)), 0o644)
	mB := &types.OutputManifest{
		JobID:   jobB.ID,
		LeaseID: lB.ID,
		Kind:    "small_http",
		Entries: []types.ArtifactEntry{
			{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 13, SHA256: "deadbeef"},
			{Name: "aa_new.txt", Kind: "small_http", RelPath: "aa_new.txt", SizeBytes: 12, SHA256: "deadbeef"},
		},
	}
	if _, err := srv.Store().BeginPromotion(lB.ID, "wrk_rj", mB, destB, nil, now); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()
	waitForStartupRecovery(t, srv2)
	waitForStartupCleanup(t, srv2)
	waitForCleanupDone(t, srv2)

	// Verify Case A.
	jA, _ := srv2.Store().GetJob(jobA.ID)
	if jA.Status != types.JobCompleted {
		t.Fatalf("expected jobA completed, got %s", jA.Status)
	}
	if _, err := os.Stat(filepath.Join(destA, bakA)); !os.IsNotExist(err) {
		t.Fatalf("expected backup removed for committed jobA, err=%v", err)
	}
	if _, err := os.Stat(storage.PromotionJournalPath(destA, lA.ID)); !os.IsNotExist(err) {
		t.Fatalf("expected journal removed for committed jobA, err=%v", err)
	}

	// Verify Case B.
	jB, _ := srv2.Store().GetJob(jobB.ID)
	if jB.Status != types.JobQueued {
		t.Fatalf("expected jobB requeued after abort, got %s", jB.Status)
	}
	gotB, err := os.ReadFile(filepath.Join(destB, "a.txt"))
	if err != nil || string(gotB) != "orig-a" {
		t.Fatalf("expected orig-a restored for jobB, got %q err=%v", string(gotB), err)
	}
	if _, err := os.Stat(filepath.Join(destB, "aa_new.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected stranded aa_new.txt removed for jobB, err=%v", err)
	}
	if gotK, err := os.ReadFile(filepath.Join(destB, "keep.txt")); err != nil || string(gotK) != "keep-me" {
		t.Fatalf("expected keep.txt untouched for jobB, got %q err=%v", string(gotK), err)
	}
	if _, err := os.Stat(storage.PromotionJournalPath(destB, lB.ID)); !os.IsNotExist(err) {
		t.Fatalf("expected journal removed for aborted jobB, err=%v", err)
	}
}

func TestArtifactUploadRejectsReservedPromotionName(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "coord")
	srv, err := New(Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"res-up","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, worker.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	caPEM, _ := os.ReadFile(paired.CACertPath)
	certPEM, _ := os.ReadFile(paired.ClientCertPath)
	keyPEM, _ := os.ReadFile(paired.ClientKeyPath)
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}

	now := time.Now().UTC()
	job := &types.Job{ID: "job_res_up", Family: types.FamilyCIDev, Name: "res-up", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	lease, _, err := srv.Store().ClaimNextLease(paired.WorkerID, func(j *types.Job) bool { return j.ID == job.ID }, now)
	if err != nil || lease == nil {
		t.Fatalf("ClaimNextLease: %v", err)
	}

	u := fmt.Sprintf("https://%s/api/v1/worker/leases/%d/artifacts?name=.columbina_journal_2.json", srv.MTLSAddr(), lease.ID)
	resp, err := cli.Post(u, "application/octet-stream", strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for reserved artifact name, got %d", resp.StatusCode)
	}
	stagingFile := filepath.Join(storage.StagingDir(dataDir, job.ID, lease.ID), ".columbina_journal_2.json")
	if _, err := os.Stat(stagingFile); !os.IsNotExist(err) {
		t.Fatalf("expected reserved artifact file not written to staging, err=%v", err)
	}
}

func TestPauseNowInterruptsInFlightArtifactUpload(t *testing.T) {
	srv, err := New(Config{
		DataDir:             filepath.Join(t.TempDir(), "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       200 * time.Millisecond,
		HealthCheckInterval: time.Second,
		StaleWorkerAfter:    15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	uploadStarted := make(chan struct{}, 1)
	var uploadCanceled atomic.Bool
	baseHandler := srv.mtlsSrv.Handler
	srv.mtlsSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/artifacts") {
			// Drain request body so net/http starts backgroundRead and propagates client disconnects to r.Context().
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case uploadStarted <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
				uploadCanceled.Store(true)
				return
			case <-time.After(10 * time.Second):
			}
		}
		baseHandler.ServeHTTP(w, r)
	})

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"pause-up","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	cfg := worker.DefaultConfig()
	cfg.WorkerName = "pause-up"
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 100
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ag, err := worker.NewAgent(wDir, paired)
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan error, 1)
	go func() { wDone <- ag.Run(wCtx) }()
	defer func() {
		wCancel()
		select {
		case <-wDone:
		case <-time.After(3 * time.Second):
		}
	}()

	job := &types.Job{
		ID:          "job_pause_upload",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "pause-upload",
		Spec:        json.RawMessage(`{"batch_items":["a","b"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 10},
	}
	if err := srv.Store().CreateJob(job, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	select {
	case <-uploadStarted:
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for artifact upload to start")
	}

	pauseResp, err := localipc.Send(context.Background(), ag.IPCAddr(), types.LocalIPCRequest{
		Action: "pause",
		Reason: "pause_during_upload",
	})
	if err != nil || !pauseResp.OK {
		t.Fatalf("pause IPC failed: resp=%+v err=%v", pauseResp, err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		j, _ := srv.Store().GetJob(job.ID)
		if uploadCanceled.Load() && j != nil && j.Status == types.JobQueued {
			if len(j.Checkpoint) == 0 {
				t.Fatalf("expected non-empty checkpoint preserved on yielded job")
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	j, _ := srv.Store().GetJob(job.ID)
	t.Fatalf("expected upload canceled promptly and job queued via yield; uploadCanceled=%v status=%v err=%q", uploadCanceled.Load(), j.Status, j.ErrorMessage)
}

func TestWorkerContinuesCompleteRetriesWhileHeartbeatsSucceed(t *testing.T) {
	srv, err := New(Config{
		DataDir:             filepath.Join(t.TempDir(), "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       200 * time.Millisecond,
		HealthCheckInterval: time.Second,
		StaleWorkerAfter:    15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	var firstCompNano atomic.Int64
	var compCalls atomic.Int32
	baseHandler := srv.mtlsSrv.Handler
	srv.mtlsSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/complete") {
			n := compCalls.Add(1)
			nowNano := time.Now().UnixNano()
			if firstCompNano.CompareAndSwap(0, nowNano) {
				http.Error(w, "temporary complete outage", http.StatusServiceUnavailable)
				return
			}
			if time.Since(time.Unix(0, firstCompNano.Load())) < 600*time.Millisecond {
				_ = n
				http.Error(w, "temporary complete outage", http.StatusServiceUnavailable)
				return
			}
		}
		baseHandler.ServeHTTP(w, r)
	})

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"hb-retry-w","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	cfg := worker.DefaultConfig()
	cfg.WorkerName = "hb-retry-w"
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 100
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ag, err := worker.NewAgent(wDir, paired)
	if err != nil {
		t.Fatal(err)
	}
	// Set retryTimeout (300ms) well below the 600ms /complete outage so only fresh heartbeats keep retries alive.
	ag.SetCompleteRetryPolicy([]time.Duration{50 * time.Millisecond}, 300*time.Millisecond)
	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan error, 1)
	go func() { wDone <- ag.Run(wCtx) }()
	defer func() {
		wCancel()
		select {
		case <-wDone:
		case <-time.After(3 * time.Second):
		}
	}()

	job := &types.Job{
		ID:          "job_hb_keeps_complete_retry",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "hb-complete-retry",
		Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 3},
	}
	if err := srv.Store().CreateJob(job, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	detail := waitForJobTerminal(t, srv, job.ID, 12*time.Second)
	if detail.Job.Status != types.JobCompleted {
		t.Fatalf("expected job completed past retry deadline while heartbeats stayed fresh, got status=%s err=%s", detail.Job.Status, detail.Job.ErrorMessage)
	}
	if detail.Job.AttemptCount != 1 {
		t.Fatalf("expected single attempt, got %d", detail.Job.AttemptCount)
	}
	if compCalls.Load() < 3 {
		t.Fatalf("expected multiple /complete retries across 600ms outage, got %d", compCalls.Load())
	}
}

func TestPauseDuringCompleteRetriesStopsRetriesAndYields(t *testing.T) {
	srv, err := New(Config{
		DataDir:             filepath.Join(t.TempDir(), "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       200 * time.Millisecond,
		HealthCheckInterval: time.Second,
		StaleWorkerAfter:    15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	first503 := make(chan struct{}, 1)
	var compCalls atomic.Int32
	baseHandler := srv.mtlsSrv.Handler
	srv.mtlsSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/complete") {
			compCalls.Add(1)
			select {
			case first503 <- struct{}{}:
			default:
			}
			http.Error(w, "temporary unavailable", http.StatusServiceUnavailable)
			return
		}
		baseHandler.ServeHTTP(w, r)
	})

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"pause-comp","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	cfg := worker.DefaultConfig()
	cfg.WorkerName = "pause-comp"
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 100
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ag, err := worker.NewAgent(wDir, paired)
	if err != nil {
		t.Fatal(err)
	}
	ag.SetCompleteRetryPolicy([]time.Duration{500 * time.Millisecond}, 5*time.Second)
	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan error, 1)
	go func() { wDone <- ag.Run(wCtx) }()
	defer func() {
		wCancel()
		select {
		case <-wDone:
		case <-time.After(3 * time.Second):
		}
	}()

	job := &types.Job{
		ID:          "job_pause_complete_retry",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "pause-complete-retry",
		Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 10},
	}
	if err := srv.Store().CreateJob(job, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	select {
	case <-first503:
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for first /complete 503")
	}

	pauseResp, err := localipc.Send(context.Background(), ag.IPCAddr(), types.LocalIPCRequest{
		Action: "pause",
		Reason: "pause_during_complete_retry",
	})
	if err != nil || !pauseResp.OK {
		t.Fatalf("pause IPC failed: resp=%+v err=%v", pauseResp, err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		j, _ := srv.Store().GetJob(job.ID)
		if j != nil && j.Status == types.JobQueued && strings.Contains(j.ErrorMessage, "pause_during_complete_retry") {
			if compCalls.Load() != 1 {
				t.Fatalf("expected /complete retries stopped after first attempt, got %d", compCalls.Load())
			}
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	j, _ := srv.Store().GetJob(job.ID)
	t.Fatalf("expected job yielded on pause during /complete retry; calls=%d status=%s err=%q", compCalls.Load(), j.Status, j.ErrorMessage)
}

func TestStartupRecoveryHandlesLegacyV1JournalUpgrade(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("leg-upg", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_leg", Name: "leg", OS: "linux", Arch: "amd64", CertSerial: "leg1", CertPEM: "pem"}, now)

	// Job 1: legacy v1 journal + staging intact -> forward recovery completes job & cleans legacy artifacts.
	job1 := &types.Job{ID: "job_leg_1", Family: types.FamilyCIDev, Name: "leg1", Spec: json.RawMessage(`{"command":["echo","1"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job1, now)
	l1, _, _ := srv.Store().ClaimNextLease("wrk_leg", func(j *types.Job) bool { return j.ID == job1.ID }, now)
	staging1 := storage.StagingDir(dataDir, job1.ID, l1.ID)
	_ = os.MkdirAll(staging1, 0o755)
	_ = os.WriteFile(filepath.Join(staging1, "a.txt"), []byte("new-1"), 0o644)
	_ = os.WriteFile(filepath.Join(staging1, "b.txt"), []byte("new-1b"), 0o644)
	dest1 := filepath.Join(dataDir, "artifacts", job1.ID)
	_ = os.MkdirAll(dest1, 0o755)
	_ = os.WriteFile(filepath.Join(dest1, "a.txt"), []byte("new-1"), 0o644)
	_ = os.WriteFile(filepath.Join(dest1, fmt.Sprintf("a.txt.columbina_bak_%d", l1.ID)), []byte("old-1"), 0o644)
	_ = os.WriteFile(storage.PromotionJournalPath(dest1, l1.ID), []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"entries":[{"rel_path":"a.txt","existed":true},{"rel_path":"b.txt","existed":false}]}`, job1.ID, l1.ID)), 0o644)
	m1, err := storage.BuildManifest(job1.ID, l1.ID, staging1, "small_http", "", dest1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Store().BeginPromotion(l1.ID, "wrk_leg", m1, dest1, nil, now); err != nil {
		t.Fatal(err)
	}

	// Job 2: legacy v1 journal + marker already committed -> finalize completes job & cleans legacy backup/journal.
	job2 := &types.Job{ID: "job_leg_2", Family: types.FamilyCIDev, Name: "leg2", Spec: json.RawMessage(`{"command":["echo","2"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job2, now)
	l2, _, _ := srv.Store().ClaimNextLease("wrk_leg", func(j *types.Job) bool { return j.ID == job2.ID }, now)
	dest2 := filepath.Join(dataDir, "artifacts", job2.ID)
	_ = os.MkdirAll(dest2, 0o755)
	_ = os.WriteFile(filepath.Join(dest2, "a.txt"), []byte("final-2"), 0o644)
	_ = os.WriteFile(filepath.Join(dest2, fmt.Sprintf("a.txt.columbina_bak_%d", l2.ID)), []byte("old-2"), 0o644)
	_ = os.WriteFile(filepath.Join(dest2, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job2.ID, l2.ID)), 0o644)
	_ = os.WriteFile(storage.PromotionJournalPath(dest2, l2.ID), []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"entries":[{"rel_path":"a.txt","existed":true}]}`, job2.ID, l2.ID)), 0o644)
	m2 := &types.OutputManifest{JobID: job2.ID, LeaseID: l2.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 7, SHA256: "deadbeef"}}}
	if _, err := srv.Store().BeginPromotion(l2.ID, "wrk_leg", m2, dest2, nil, now); err != nil {
		t.Fatal(err)
	}

	// Job 3: legacy v1 journal + staging missing -> abort restores orig-3, deletes stranded aa_new.txt, requeues job.
	job3 := &types.Job{ID: "job_leg_3", Family: types.FamilyCIDev, Name: "leg3", Spec: json.RawMessage(`{"command":["echo","3"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job3, now)
	l3, _, _ := srv.Store().ClaimNextLease("wrk_leg", func(j *types.Job) bool { return j.ID == job3.ID }, now)
	dest3 := filepath.Join(dataDir, "artifacts", job3.ID)
	_ = os.MkdirAll(dest3, 0o755)
	_ = os.WriteFile(filepath.Join(dest3, "a.txt"), []byte("partial-3"), 0o644)
	_ = os.WriteFile(filepath.Join(dest3, fmt.Sprintf("a.txt.columbina_bak_%d", l3.ID)), []byte("orig-3"), 0o644)
	_ = os.WriteFile(filepath.Join(dest3, "aa_new.txt"), []byte("stranded-3"), 0o644)
	_ = os.WriteFile(storage.PromotionJournalPath(dest3, l3.ID), []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"entries":[{"rel_path":"a.txt","existed":true},{"rel_path":"aa_new.txt","existed":false}]}`, job3.ID, l3.ID)), 0o644)
	m3 := &types.OutputManifest{JobID: job3.ID, LeaseID: l3.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 9, SHA256: "deadbeef"}}}
	if _, err := srv.Store().BeginPromotion(l3.ID, "wrk_leg", m3, dest3, nil, now); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()
	waitForStartupRecovery(t, srv2)
	waitForStartupCleanup(t, srv2)
	waitForCleanupDone(t, srv2)

	j1, _ := srv2.Store().GetJob(job1.ID)
	if j1.Status != types.JobCompleted {
		t.Fatalf("expected legacy job1 completed, got %s err=%s", j1.Status, j1.ErrorMessage)
	}
	if _, err := os.Stat(storage.PromotionJournalPath(dest1, l1.ID)); !os.IsNotExist(err) {
		t.Fatalf("expected job1 legacy journal removed, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dest1, fmt.Sprintf("a.txt.columbina_bak_%d", l1.ID))); !os.IsNotExist(err) {
		t.Fatalf("expected job1 legacy backup removed, err=%v", err)
	}

	j2, _ := srv2.Store().GetJob(job2.ID)
	if j2.Status != types.JobCompleted {
		t.Fatalf("expected legacy job2 completed, got %s err=%s", j2.Status, j2.ErrorMessage)
	}
	if _, err := os.Stat(storage.PromotionJournalPath(dest2, l2.ID)); !os.IsNotExist(err) {
		t.Fatalf("expected job2 legacy journal removed, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dest2, fmt.Sprintf("a.txt.columbina_bak_%d", l2.ID))); !os.IsNotExist(err) {
		t.Fatalf("expected job2 legacy backup removed, err=%v", err)
	}

	j3, _ := srv2.Store().GetJob(job3.ID)
	if j3.Status != types.JobQueued {
		t.Fatalf("expected legacy job3 requeued after abort (not stuck promoting), got %s err=%s", j3.Status, j3.ErrorMessage)
	}
	if got, _ := os.ReadFile(filepath.Join(dest3, "a.txt")); string(got) != "orig-3" {
		t.Fatalf("expected orig-3 restored for job3, got %q", string(got))
	}
	if _, err := os.Stat(filepath.Join(dest3, "aa_new.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected stranded aa_new.txt removed for job3, err=%v", err)
	}
	if _, err := os.Stat(storage.PromotionJournalPath(dest3, l3.ID)); !os.IsNotExist(err) {
		t.Fatalf("expected job3 legacy journal removed, err=%v", err)
	}
}

func TestPauseDuringInFlightCompleteReportsFinalizingAndSettles(t *testing.T) {
	srv, err := New(Config{
		DataDir:             filepath.Join(t.TempDir(), "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       200 * time.Millisecond,
		HealthCheckInterval: time.Second,
		StaleWorkerAfter:    15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	inComplete := make(chan struct{}, 1)
	releaseComplete := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseComplete) })
	}
	defer release()

	baseHandler := srv.mtlsSrv.Handler
	srv.mtlsSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/complete") {
			select {
			case inComplete <- struct{}{}:
			default:
			}
			<-releaseComplete
		}
		baseHandler.ServeHTTP(w, r)
	})

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		release()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"fin-pause","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	cfg := worker.DefaultConfig()
	cfg.WorkerName = "fin-pause"
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 100
	cfg.Consent.OptedIn = true
	cfg.Consent.MaxHostCPUPercent = 100
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ag, err := worker.NewAgent(wDir, paired)
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan error, 1)
	go func() { wDone <- ag.Run(wCtx) }()
	defer func() {
		release()
		wCancel()
		select {
		case <-wDone:
		case <-time.After(3 * time.Second):
		}
	}()

	job1 := &types.Job{
		ID:          "job_inflight_comp_1",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "inflight-1",
		Spec:        json.RawMessage(`{"batch_items":["a"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 10},
	}
	if err := srv.Store().CreateJob(job1, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	select {
	case <-inComplete:
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for in-flight /complete")
	}

	job2 := &types.Job{
		ID:          "job_inflight_comp_2",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "inflight-2",
		Spec:        json.RawMessage(`{"batch_items":["b"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 10},
	}
	if err := srv.Store().CreateJob(job2, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	pauseResp, err := localipc.Send(context.Background(), ag.IPCAddr(), types.LocalIPCRequest{
		Action: "pause",
		Reason: "pause_during_inflight_complete",
	})
	if err != nil || !pauseResp.OK {
		t.Fatalf("pause IPC failed: resp=%+v err=%v", pauseResp, err)
	}
	if !pauseResp.Paused || !pauseResp.Finalizing || !strings.Contains(pauseResp.Message, "finalizing") {
		t.Fatalf("expected paused=true finalizing=true message mentioning finalizing, got %+v", pauseResp)
	}

	// Release the in-flight commit: Job 1 settles as completed, while Job 2 remains queued.
	release()
	detail1 := waitForJobTerminal(t, srv, job1.ID, 8*time.Second)
	if detail1.Job.Status != types.JobCompleted {
		t.Fatalf("expected job1 completed after settling in-flight /complete, got %s err=%s", detail1.Job.Status, detail1.Job.ErrorMessage)
	}
	time.Sleep(400 * time.Millisecond)
	j2, _ := srv.Store().GetJob(job2.ID)
	if j2.Status != types.JobQueued {
		t.Fatalf("expected paused worker to leave job2 queued, got %s", j2.Status)
	}
}

func TestStartupRecoveryRetriesFailedPostCommitCleanupOnCompletedJob(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("post-clean", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_pc", Name: "pc", OS: "linux", Arch: "amd64", CertSerial: "pc1", CertPEM: "pem"}, now)

	job := &types.Job{ID: "job_pc_done", Family: types.FamilyCIDev, Name: "pc", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	l, _, _ := srv.Store().ClaimNextLease("wrk_pc", func(j *types.Job) bool { return j.ID == job.ID }, now)
	dest := filepath.Join(dataDir, "artifacts", job.ID)
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-ok"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job.ID, l.ID)), 0o644)

	stageRel := fmt.Sprintf("a.txt.columbina_stage_%d_tokPC", l.ID)
	bakRel := fmt.Sprintf("a.txt.columbina_bak_%d_tokPC", l.ID)
	stageTmpPath := filepath.Join(dest, stageRel+".columbina_tmp")
	bakPath := filepath.Join(dest, bakRel)
	jPath := storage.PromotionJournalPath(dest, l.ID)
	_ = os.WriteFile(stageTmpPath, []byte("leftover-tmp"), 0o644)
	_ = os.WriteFile(bakPath, []byte("old-a"), 0o644)
	_ = os.WriteFile(jPath, []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokPC","entries":[{"rel_path":"a.txt","existed":true,"stage_rel":"%s","backup_rel":"%s"}]}`, job.ID, l.ID, stageRel, bakRel)), 0o644)

	m := &types.OutputManifest{JobID: job.ID, LeaseID: l.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 8, SHA256: "abc"}}}
	if _, err := srv.Store().BeginPromotion(l.ID, "wrk_pc", m, dest, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().FinalizePromotion(l.ID, "wrk_pc", m, dest, now); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()
	select {
	case <-srv2.startupCleanupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for startup completed-job cleanup")
	}

	for _, p := range []string{stageTmpPath, bakPath, jPath} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected leftover %s cleaned on restart, err=%v", p, err)
		}
	}
	if got, _ := os.ReadFile(filepath.Join(dest, "a.txt")); string(got) != "final-ok" {
		t.Fatalf("expected final-ok preserved, got %q", string(got))
	}
	if _, _, ok := storage.ReadPromotionMarker(dest); !ok {
		t.Fatal("expected promotion marker preserved")
	}
}

func TestStartupRecoveryCleansCompletedJobStagingCheckpointsAndTempDir(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	shareRoot := filepath.Join(base, "share")
	_ = os.MkdirAll(shareRoot, 0o755)
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		SharedMounts:        map[string]string{"media": shareRoot},
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("all-clean", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_ac", Name: "ac", OS: "linux", Arch: "amd64", CertSerial: "ac1", CertPEM: "pem"}, now)

	job := &types.Job{ID: "job_ac_done", Family: types.FamilyMedia, Name: "ac", Spec: json.RawMessage(`{"input_share_path":"share://media/in.bin","output_share_path":"share://media/out"}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	l, _, _ := srv.Store().ClaimNextLease("wrk_ac", func(j *types.Job) bool { return j.ID == job.ID }, now)

	stagingRel := fmt.Sprintf(".staging/%s_%d", job.ID, l.ID)
	stagingLocal := filepath.Join(shareRoot, filepath.FromSlash(stagingRel))
	ckptDir := filepath.Join(shareRoot, ".checkpoints", job.ID)
	dest := filepath.Join(shareRoot, "out")
	promTmp := storage.PromotingTempDir(dest, l.ID)
	for _, d := range []string{stagingLocal, ckptDir, dest, promTmp} {
		_ = os.MkdirAll(d, 0o755)
	}
	_ = os.WriteFile(filepath.Join(stagingLocal, "video.bin"), []byte("staged"), 0o644)
	_ = os.WriteFile(filepath.Join(ckptDir, "lease_1_video.bin.part"), []byte("ckpt"), 0o644)
	_ = os.WriteFile(filepath.Join(promTmp, "partial"), []byte("tmp"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, "video.bin"), []byte("final-video"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job.ID, l.ID)), 0o644)
	jPath := storage.PromotionJournalPath(dest, l.ID)
	_ = os.WriteFile(jPath, []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokAC","entries":[{"rel_path":"video.bin","existed":false,"stage_rel":"video.bin.columbina_stage_%d_tokAC"}]}`, job.ID, l.ID, l.ID)), 0o644)

	m := &types.OutputManifest{
		JobID:          job.ID,
		LeaseID:        l.ID,
		Kind:           "shared_storage",
		StagingLogical: "share://media/" + stagingRel,
		DestinationDir: dest,
		Entries:        []types.ArtifactEntry{{Name: "video.bin", Kind: "shared_storage", RelPath: "video.bin", SizeBytes: 11, SHA256: "abc"}},
	}
	if _, err := srv.Store().BeginPromotion(l.ID, "wrk_ac", m, dest, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().FinalizePromotion(l.ID, "wrk_ac", m, dest, now); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()
	select {
	case <-srv2.startupCleanupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for startup completed-job cleanup")
	}

	for _, p := range []string{stagingLocal, ckptDir, promTmp, jPath} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected leftover %s removed during startup recovery, err=%v", p, err)
		}
	}
	if got, _ := os.ReadFile(filepath.Join(dest, "video.bin")); string(got) != "final-video" {
		t.Fatalf("expected final-video preserved, got %q", string(got))
	}
}

func TestCleanupDoesNotFollowMountSymlinksOutsideMount(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	shareRoot := filepath.Join(base, "share")
	outsideDir := filepath.Join(base, "outside")
	if err := os.MkdirAll(shareRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		SharedMounts:        map[string]string{"media": shareRoot},
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("sym-clean", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_sc", Name: "sc", OS: "linux", Arch: "amd64", CertSerial: "sc1", CertPEM: "pem"}, now)
	job := &types.Job{ID: "job_sym_clean", Family: types.FamilyMedia, Name: "sc", Spec: json.RawMessage(`{"input_share_path":"share://media/in.bin","output_share_path":"share://media/out"}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	l, _, _ := srv.Store().ClaimNextLease("wrk_sc", func(j *types.Job) bool { return j.ID == job.ID }, now)

	stagingRel := storage.StagingRelPath(job.ID, l.ID)
	outsideCkptDir := filepath.Join(outsideDir, "ckpts", job.ID)
	outsideStgDir := filepath.Join(outsideDir, "stg", fmt.Sprintf("%s_%d", job.ID, l.ID))
	for _, d := range []string{outsideCkptDir, outsideStgDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	ckptPrecious := filepath.Join(outsideCkptDir, "precious.txt")
	stgPrecious := filepath.Join(outsideStgDir, "precious.txt")
	_ = os.WriteFile(ckptPrecious, []byte("keep-ckpt"), 0o644)
	_ = os.WriteFile(stgPrecious, []byte("keep-stg"), 0o644)

	if err := os.Symlink(filepath.Join(outsideDir, "ckpts"), filepath.Join(shareRoot, ".checkpoints")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := os.Symlink(filepath.Join(outsideDir, "stg"), filepath.Join(shareRoot, ".staging")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	dest := filepath.Join(shareRoot, "out")
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(dest, "video.bin"), []byte("final-video"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job.ID, l.ID)), 0o644)

	m := &types.OutputManifest{
		JobID:          job.ID,
		LeaseID:        l.ID,
		Kind:           "shared_storage",
		StagingLogical: "share://media/" + stagingRel,
		DestinationDir: dest,
		Entries:        []types.ArtifactEntry{{Name: "video.bin", Kind: "shared_storage", RelPath: "video.bin", SizeBytes: 11, SHA256: "abc"}},
	}
	if _, err := srv.Store().BeginPromotion(l.ID, "wrk_sc", m, dest, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().FinalizePromotion(l.ID, "wrk_sc", m, dest, now); err != nil {
		t.Fatal(err)
	}

	// Both completed-job reconciliation and stale staging cleanup must refuse symlink traversal.
	srv.reconcilePendingPromotions()
	srv.cleanupStaleStaging([]string{stagingRel})

	if got, err := os.ReadFile(ckptPrecious); err != nil || string(got) != "keep-ckpt" {
		t.Fatalf("outside checkpoint file deleted or changed: got=%q err=%v", string(got), err)
	}
	if got, err := os.ReadFile(stgPrecious); err != nil || string(got) != "keep-stg" {
		t.Fatalf("outside staging file deleted or changed: got=%q err=%v", string(got), err)
	}
	pending, err := srv.Store().ListJobsPendingCleanup()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != job.ID {
		t.Fatalf("expected %s to remain cleanup_pending after symlink rejection, got %+v", job.ID, pending)
	}
}

func TestReconcileCompletedCleanupReleasesPromoteMuAndClearsPendingFlag(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("unlock-clean", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_uc", Name: "uc", OS: "linux", Arch: "amd64", CertSerial: "uc1", CertPEM: "pem"}, now)
	job := &types.Job{ID: "job_uc_done", Family: types.FamilyCIDev, Name: "uc", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	l, _, _ := srv.Store().ClaimNextLease("wrk_uc", func(j *types.Job) bool { return j.ID == job.ID }, now)

	stagingLocal := storage.StagingDir(dataDir, job.ID, l.ID)
	dest := filepath.Join(dataDir, "artifacts", job.ID)
	_ = os.MkdirAll(stagingLocal, 0o755)
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(stagingLocal, "a.txt"), []byte("staged"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-ok"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job.ID, l.ID)), 0o644)
	// Leave only a standalone journalTmp (no journalPath) to verify recovery retries and removes it.
	jTmp := storage.PromotionJournalPath(dest, l.ID) + ".columbina_tmp"
	_ = os.WriteFile(jTmp, []byte("orphan"), 0o644)

	m := &types.OutputManifest{JobID: job.ID, LeaseID: l.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 8, SHA256: "abc"}}}
	if _, err := srv.Store().BeginPromotion(l.ID, "wrk_uc", m, dest, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().FinalizePromotion(l.ID, "wrk_uc", m, dest, now); err != nil {
		t.Fatal(err)
	}

	hookFired := false
	promoteUnlocked := false
	srv.cleanupSweepHook = func(jobID string) {
		if jobID == job.ID {
			hookFired = true
			if srv.tryLockJobPromotion(jobID) {
				promoteUnlocked = true
			}
		}
	}

	srv.reconcilePendingPromotions()
	if !hookFired {
		t.Fatal("expected cleanupSweepHook to fire")
	}
	if !promoteUnlocked {
		t.Fatal("expected promoteMu to be unlocked during completed-job cleanup")
	}
	for _, p := range []string{stagingLocal, jTmp} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected leftover %s removed, err=%v", p, err)
		}
	}
	pending, err := srv.Store().ListJobsPendingCleanup()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("expected 0 jobs pending cleanup after sweep, got %d", len(pending))
	}
}

func TestReconcileRetainsCleanupPendingWhenMarkerMissingOrCorrupt(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("bad-marker", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_bm", Name: "bm", OS: "linux", Arch: "amd64", CertSerial: "bm1", CertPEM: "pem"}, now)
	job := &types.Job{ID: "job_bm_done", Family: types.FamilyCIDev, Name: "bm", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	l, _, _ := srv.Store().ClaimNextLease("wrk_bm", func(j *types.Job) bool { return j.ID == job.ID }, now)

	dest := filepath.Join(dataDir, "artifacts", job.ID)
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-ok"), 0o644)
	markerPath := filepath.Join(dest, storage.PromotedMarker)
	_ = os.WriteFile(markerPath, []byte("corrupt-marker"), 0o644)
	jPath := storage.PromotionJournalPath(dest, l.ID)
	_ = os.WriteFile(jPath, []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokBM","entries":[]}`, job.ID, l.ID)), 0o644)

	m := &types.OutputManifest{JobID: job.ID, LeaseID: l.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 8, SHA256: "abc"}}}
	if _, err := srv.Store().BeginPromotion(l.ID, "wrk_bm", m, dest, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().FinalizePromotion(l.ID, "wrk_bm", m, dest, now); err != nil {
		t.Fatal(err)
	}

	// Corrupt marker must fail cleanup and retain cleanup_pending=1 + journal.
	srv.reconcilePendingPromotions()
	pending, err := srv.Store().ListJobsPendingCleanup()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != job.ID {
		t.Fatalf("expected %s to stay cleanup_pending on corrupt marker, got %+v", job.ID, pending)
	}
	if _, err := os.Stat(jPath); err != nil {
		t.Fatalf("expected journal retained on corrupt marker, err=%v", err)
	}

	// Missing marker with journal still present must also retain cleanup_pending=1.
	_ = os.Remove(markerPath)
	srv.reconcilePendingPromotions()
	pending, err = srv.Store().ListJobsPendingCleanup()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != job.ID {
		t.Fatalf("expected %s to stay cleanup_pending when marker missing with journal, got %+v", job.ID, pending)
	}

	// Once marker is restored, retry cleans the journal and clears cleanup_pending.
	_ = os.WriteFile(markerPath, []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job.ID, l.ID)), 0o644)
	srv.reconcilePendingPromotions()
	if _, err := os.Stat(jPath); !os.IsNotExist(err) {
		t.Fatalf("expected journal deleted after marker restored, err=%v", err)
	}
	pending, err = srv.Store().ListJobsPendingCleanup()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("expected 0 pending cleanup after retry, got %d", len(pending))
	}
}

func TestStartupBindsListenersBeforeSlowCompletedCleanup(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("slow-startup", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_ss", Name: "ss", OS: "linux", Arch: "amd64", CertSerial: "ss1", CertPEM: "pem"}, now)
	job := &types.Job{ID: "job_ss_done", Family: types.FamilyCIDev, Name: "ss", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	l, _, _ := srv.Store().ClaimNextLease("wrk_ss", func(j *types.Job) bool { return j.ID == job.ID }, now)

	dest := filepath.Join(dataDir, "artifacts", job.ID)
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-ok"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job.ID, l.ID)), 0o644)
	jPath := storage.PromotionJournalPath(dest, l.ID)
	_ = os.WriteFile(jPath, []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokSS","entries":[]}`, job.ID, l.ID)), 0o644)

	m := &types.OutputManifest{JobID: job.ID, LeaseID: l.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 8, SHA256: "abc"}}}
	if _, err := srv.Store().BeginPromotion(l.ID, "wrk_ss", m, dest, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().FinalizePromotion(l.ID, "wrk_ss", m, dest, now); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cleanupStarted := make(chan struct{}, 1)
	releaseCleanup := make(chan struct{})
	var closeOnce sync.Once
	unlockCleanup := func() { closeOnce.Do(func() { close(releaseCleanup) }) }
	defer unlockCleanup()

	srv2.cleanupSweepHook = func(jobID string) {
		if jobID == job.ID {
			select {
			case cleanupStarted <- struct{}{}:
			default:
			}
			<-releaseCleanup
		}
	}

	// Start must return and bind listeners immediately even while background cleanup is blocked.
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		unlockCleanup()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()

	select {
	case <-cleanupStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for background startup cleanup to start")
	}

	if srv2.AdminAddr() == "" || srv2.MTLSAddr() == "" {
		t.Fatalf("expected listeners bound while cleanup blocked, admin=%q mtls=%q", srv2.AdminAddr(), srv2.MTLSAddr())
	}
	resp, err := http.Get("http://" + srv2.AdminAddr() + "/api/v1/status")
	if err != nil {
		t.Fatalf("expected /api/v1/status reachable while cleanup blocked: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /api/v1/status, got %d", resp.StatusCode)
	}

	unlockCleanup()
	select {
	case <-srv2.startupCleanupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for startupCleanupDone")
	}
	if _, err := os.Stat(jPath); !os.IsNotExist(err) {
		t.Fatalf("expected journal deleted after background startup cleanup, err=%v", err)
	}
	pending, err := srv2.Store().ListJobsPendingCleanup()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("expected 0 jobs pending cleanup, got %d", len(pending))
	}
}

func waitForStartupRecovery(t *testing.T, srv *Server) {
	t.Helper()
	select {
	case <-srv.startupRecoveryDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for startupRecoveryDone")
	}
}

func waitForStartupCleanup(t *testing.T, srv *Server) {
	t.Helper()
	select {
	case <-srv.startupCleanupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for startupCleanupDone")
	}
}

func waitForCleanupDone(t *testing.T, srv *Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		pending, err := srv.Store().ListJobsPendingCleanup()
		if err != nil {
			t.Fatalf("ListJobsPendingCleanup: %v", err)
		}
		if len(pending) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	pending, _ := srv.Store().ListJobsPendingCleanup()
	t.Fatalf("timed out waiting for cleanup_pending to drain, remaining=%d", len(pending))
}

func TestSlowCleanupDoesNotBlockHealthChecksOrLeaseComplete(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       50 * time.Millisecond,
		HealthCheckInterval: 50 * time.Millisecond,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("slow-hist", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_sh", Name: "sh", OS: "linux", Arch: "amd64", CertSerial: "sh1", CertPEM: "pem"}, now)
	histJob := &types.Job{ID: "job_slow_hist", Family: types.FamilyCIDev, Name: "hist", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(histJob, now)
	hl, _, _ := srv.Store().ClaimNextLease("wrk_sh", func(j *types.Job) bool { return j.ID == histJob.ID }, now)

	histDest := filepath.Join(dataDir, "artifacts", histJob.ID)
	_ = os.MkdirAll(histDest, 0o755)
	_ = os.WriteFile(filepath.Join(histDest, "a.txt"), []byte("hist-ok"), 0o644)
	_ = os.WriteFile(filepath.Join(histDest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", histJob.ID, hl.ID)), 0o644)
	histJournal := storage.PromotionJournalPath(histDest, hl.ID)
	_ = os.WriteFile(histJournal, []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokSH","entries":[]}`, histJob.ID, hl.ID)), 0o644)
	hm := &types.OutputManifest{JobID: histJob.ID, LeaseID: hl.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 7, SHA256: "abc"}}}
	if _, err := srv.Store().BeginPromotion(hl.ID, "wrk_sh", hm, histDest, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().FinalizePromotion(hl.ID, "wrk_sh", hm, histDest, now); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	histStarted := make(chan struct{}, 1)
	releaseHist := make(chan struct{})
	var closeOnce sync.Once
	unlockHist := func() { closeOnce.Do(func() { close(releaseHist) }) }
	defer unlockHist()

	srv2.cleanupSweepHook = func(jobID string) {
		if jobID == histJob.ID {
			select {
			case histStarted <- struct{}{}:
			default:
			}
			<-releaseHist
		}
	}

	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		unlockHist()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()

	select {
	case <-histStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cleanupLoop to enter slow historical job")
	}

	// 1. Background sweepTicker must still expire stale leases while historical cleanup is blocked.
	expJob := &types.Job{ID: "job_exp_check", Family: types.FamilyCIDev, Name: "exp", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 1}}
	_ = srv2.Store().CreateJob(expJob, time.Now().UTC().Add(-10*time.Second))
	if _, _, err := srv2.Store().ClaimNextLease("wrk_sh", func(j *types.Job) bool { return j.ID == expJob.ID }, time.Now().UTC().Add(-10*time.Second)); err != nil {
		t.Fatalf("ClaimNextLease expired: %v", err)
	}
	expDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(expDeadline) {
		j, _ := srv2.Store().GetJob(expJob.ID)
		if j != nil && j.Status == types.JobQueued {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if j, _ := srv2.Store().GetJob(expJob.ID); j == nil || j.Status != types.JobQueued {
		t.Fatalf("expected sweepTicker to expire stale lease while cleanup blocked, got %+v", j)
	}

	// 2. /complete for a new job must return 200 OK promptly without blocking on cleanupMu.
	tokResp, err := http.Post("http://"+srv2.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"fast-w","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	paired, err := worker.Pair(context.Background(), "https://"+srv2.MTLSAddr(), info.Token, srv2.CAFingerprint(), wDir, worker.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	caPEM, _ := os.ReadFile(paired.CACertPath)
	certPEM, _ := os.ReadFile(paired.ClientCertPath)
	keyPEM, _ := os.ReadFile(paired.ClientKeyPath)
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}

	fastJob := &types.Job{ID: "job_fast_comp", Family: types.FamilyCIDev, Name: "fast", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv2.Store().CreateJob(fastJob, time.Now().UTC())
	fl, _, err := srv2.Store().ClaimNextLease(paired.WorkerID, func(j *types.Job) bool { return j.ID == fastJob.ID }, time.Now().UTC())
	if err != nil || fl == nil {
		t.Fatalf("ClaimNextLease fast: %v", err)
	}
	upURL := fmt.Sprintf("https://%s/api/v1/worker/leases/%d/artifacts?name=out.txt", srv2.MTLSAddr(), fl.ID)
	upResp, err := cli.Post(upURL, "application/octet-stream", strings.NewReader("fast-result"))
	if err != nil {
		t.Fatal(err)
	}
	upResp.Body.Close()
	if upResp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 Created uploading artifact, got %d", upResp.StatusCode)
	}
	fastStaging := storage.StagingDir(dataDir, fastJob.ID, fl.ID)
	fastManifest, err := storage.BuildManifest(fastJob.ID, fl.ID, fastStaging, "small_http", "", filepath.Join(dataDir, "artifacts", fastJob.ID))
	if err != nil {
		t.Fatal(err)
	}
	compBody, _ := json.Marshal(types.CompleteRequest{Manifest: fastManifest})
	compURL := fmt.Sprintf("https://%s/api/v1/worker/leases/%d/complete", srv2.MTLSAddr(), fl.ID)
	compResp, err := cli.Post(compURL, "application/json", bytes.NewReader(compBody))
	if err != nil {
		t.Fatalf("expected /complete to return promptly while historical cleanup blocked: %v", err)
	}
	compResp.Body.Close()
	if compResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /complete, got %d", compResp.StatusCode)
	}
	if fj, _ := srv2.Store().GetJob(fastJob.ID); fj == nil || fj.Status != types.JobCompleted {
		t.Fatalf("expected fastJob completed, got %+v", fj)
	}

	// Unblock historical cleanup; both jobs' leftovers must then be reclaimed.
	unlockHist()
	waitForStartupCleanup(t, srv2)
	waitForCleanupDone(t, srv2)
	if _, err := os.Stat(histJournal); !os.IsNotExist(err) {
		t.Fatalf("expected histJournal cleaned after unblock, err=%v", err)
	}
	if _, err := os.Stat(fastStaging); !os.IsNotExist(err) {
		t.Fatalf("expected fastStaging cleaned after unblock, err=%v", err)
	}
}

func TestStartupRecoveryOfPromotingJobDoesNotBlockListenersOnCleanup(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("rec-nonblock", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_rn", Name: "rn", OS: "linux", Arch: "amd64", CertSerial: "rn1", CertPEM: "pem"}, now)
	job := &types.Job{ID: "job_rn_prom", Family: types.FamilyCIDev, Name: "rn", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	l, _, _ := srv.Store().ClaimNextLease("wrk_rn", func(j *types.Job) bool { return j.ID == job.ID }, now)

	dest := filepath.Join(dataDir, "artifacts", job.ID)
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-ok"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job.ID, l.ID)), 0o644)
	jPath := storage.PromotionJournalPath(dest, l.ID)
	_ = os.WriteFile(jPath, []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokRN","entries":[]}`, job.ID, l.ID)), 0o644)

	m := &types.OutputManifest{JobID: job.ID, LeaseID: l.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 8, SHA256: "abc"}}}
	if _, err := srv.Store().BeginPromotion(l.ID, "wrk_rn", m, dest, nil, now); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cleanupStarted := make(chan struct{}, 1)
	releaseCleanup := make(chan struct{})
	var closeOnce sync.Once
	unlockCleanup := func() { closeOnce.Do(func() { close(releaseCleanup) }) }
	defer unlockCleanup()

	srv2.cleanupSweepHook = func(jobID string) {
		if jobID == job.ID {
			select {
			case cleanupStarted <- struct{}{}:
			default:
			}
			<-releaseCleanup
		}
	}

	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		unlockCleanup()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()

	select {
	case <-cleanupStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cleanupLoop to start recovery job cleanup")
	}
	waitForStartupRecovery(t, srv2)

	if j, _ := srv2.Store().GetJob(job.ID); j == nil || j.Status != types.JobCompleted {
		t.Fatalf("expected recovery job finalized to JobCompleted before cleanup finished, got %+v", j)
	}
	resp, err := http.Get("http://" + srv2.AdminAddr() + "/api/v1/status")
	if err != nil {
		t.Fatalf("expected /api/v1/status reachable while recovery cleanup blocked: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /api/v1/status, got %d", resp.StatusCode)
	}

	unlockCleanup()
	waitForStartupCleanup(t, srv2)
	waitForCleanupDone(t, srv2)
	if _, err := os.Stat(jPath); !os.IsNotExist(err) {
		t.Fatalf("expected journal deleted after recovery cleanup unblocked, err=%v", err)
	}
}

func TestSlowPromotionRecoveryDoesNotBlockStartupLeaseExpiryOrUnrelatedComplete(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       50 * time.Millisecond,
		HealthCheckInterval: 50 * time.Millisecond,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("slow-rec", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_sr", Name: "sr", OS: "linux", Arch: "amd64", CertSerial: "sr1", CertPEM: "pem"}, now)
	slowJob := &types.Job{ID: "job_slow_rec", Family: types.FamilyCIDev, Name: "slow-rec", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(slowJob, now)
	sl, _, _ := srv.Store().ClaimNextLease("wrk_sr", func(j *types.Job) bool { return j.ID == slowJob.ID }, now)

	dest := filepath.Join(dataDir, "artifacts", slowJob.ID)
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-sr"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", slowJob.ID, sl.ID)), 0o644)
	jPath := storage.PromotionJournalPath(dest, sl.ID)
	_ = os.WriteFile(jPath, []byte(fmt.Sprintf(`{"job_id":"%s","lease_id":%d,"run_token":"tokSR","entries":[]}`, slowJob.ID, sl.ID)), 0o644)
	sm := &types.OutputManifest{JobID: slowJob.ID, LeaseID: sl.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 8, SHA256: "abc"}}}
	if _, err := srv.Store().BeginPromotion(sl.ID, "wrk_sr", sm, dest, nil, now); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	recEntered := make(chan struct{}, 1)
	releaseRec := make(chan struct{})
	var closeOnce sync.Once
	unlockRec := func() { closeOnce.Do(func() { close(releaseRec) }) }
	defer unlockRec()

	srv2.beforeRecoveryJobHook = func(jobID string) {
		if jobID == slowJob.ID {
			select {
			case recEntered <- struct{}{}:
			default:
			}
			<-releaseRec
		}
	}

	// Start must bind listeners immediately even while recovery is blocked on slowJob.
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		unlockRec()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()

	select {
	case <-recEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for recoveryLoop to enter job_slow_rec")
	}

	// 1. /api/v1/status responds while recovery is blocked.
	statusResp, err := http.Get("http://" + srv2.AdminAddr() + "/api/v1/status")
	if err != nil {
		t.Fatalf("status GET failed while recovery blocked: %v", err)
	}
	statusResp.Body.Close()
	if statusResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /api/v1/status, got %d", statusResp.StatusCode)
	}

	// 2. sweepTicker still expires stale leases while recovery is blocked.
	expJob := &types.Job{ID: "job_exp_rec", Family: types.FamilyCIDev, Name: "exp", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 1}}
	_ = srv2.Store().CreateJob(expJob, time.Now().UTC().Add(-10*time.Second))
	if _, _, err := srv2.Store().ClaimNextLease("wrk_sr", func(j *types.Job) bool { return j.ID == expJob.ID }, time.Now().UTC().Add(-10*time.Second)); err != nil {
		t.Fatalf("ClaimNextLease expired: %v", err)
	}
	expDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(expDeadline) {
		j, _ := srv2.Store().GetJob(expJob.ID)
		if j != nil && j.Status == types.JobQueued {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if j, _ := srv2.Store().GetJob(expJob.ID); j == nil || j.Status != types.JobQueued {
		t.Fatalf("expected stale lease expired while recovery blocked, got %+v", j)
	}

	// 3. Unrelated job /complete succeeds promptly while job_slow_rec holds only its own per-job lock.
	tokResp, err := http.Post("http://"+srv2.AdminAddr()+"/api/v1/pairing/tokens", "application/json", strings.NewReader(`{"label":"unrel-w","ttl_minutes":5}`))
	if err != nil {
		t.Fatal(err)
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)
	tokResp.Body.Close()

	wDir := filepath.Join(t.TempDir(), "w")
	paired, err := worker.Pair(context.Background(), "https://"+srv2.MTLSAddr(), info.Token, srv2.CAFingerprint(), wDir, worker.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	caPEM, _ := os.ReadFile(paired.CACertPath)
	certPEM, _ := os.ReadFile(paired.ClientCertPath)
	keyPEM, _ := os.ReadFile(paired.ClientKeyPath)
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}

	unrelJob := &types.Job{ID: "job_unrel_comp", Family: types.FamilyCIDev, Name: "unrel", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv2.Store().CreateJob(unrelJob, time.Now().UTC())
	ul, _, err := srv2.Store().ClaimNextLease(paired.WorkerID, func(j *types.Job) bool { return j.ID == unrelJob.ID }, time.Now().UTC())
	if err != nil || ul == nil {
		t.Fatalf("ClaimNextLease unrel: %v", err)
	}
	upURL := fmt.Sprintf("https://%s/api/v1/worker/leases/%d/artifacts?name=out.txt", srv2.MTLSAddr(), ul.ID)
	upResp, err := cli.Post(upURL, "application/octet-stream", strings.NewReader("unrel-result"))
	if err != nil {
		t.Fatal(err)
	}
	upResp.Body.Close()
	if upResp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d", upResp.StatusCode)
	}
	unrelStaging := storage.StagingDir(dataDir, unrelJob.ID, ul.ID)
	unrelManifest, err := storage.BuildManifest(unrelJob.ID, ul.ID, unrelStaging, "small_http", "", filepath.Join(dataDir, "artifacts", unrelJob.ID))
	if err != nil {
		t.Fatal(err)
	}
	compBody, _ := json.Marshal(types.CompleteRequest{Manifest: unrelManifest})
	compURL := fmt.Sprintf("https://%s/api/v1/worker/leases/%d/complete", srv2.MTLSAddr(), ul.ID)
	compResp, err := cli.Post(compURL, "application/json", bytes.NewReader(compBody))
	if err != nil {
		t.Fatalf("expected unrelated /complete to succeed while slowJob recovery blocked: %v", err)
	}
	compResp.Body.Close()
	if compResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /complete, got %d", compResp.StatusCode)
	}
	if uj, _ := srv2.Store().GetJob(unrelJob.ID); uj == nil || uj.Status != types.JobCompleted {
		t.Fatalf("expected unrelJob completed, got %+v", uj)
	}

	unlockRec()
	waitForStartupRecovery(t, srv2)
	waitForCleanupDone(t, srv2)
	if sj, _ := srv2.Store().GetJob(slowJob.ID); sj == nil || sj.Status != types.JobCompleted {
		t.Fatalf("expected slowJob completed after unblock, got %+v", sj)
	}
	if _, err := os.Stat(jPath); !os.IsNotExist(err) {
		t.Fatalf("expected slowJob journal removed after unblock, err=%v", err)
	}
}

func TestShutdownDeadlineReturnsErrorAndDefersStoreClose(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "coord")
	cfg := Config{
		DataDir:             dataDir,
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       time.Hour,
		HealthCheckInterval: time.Hour,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok, _ := srv.Store().CreatePairingToken("sd-deadline", 5*time.Minute, now)
	_ = srv.Store().ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_sd", Name: "sd", OS: "linux", Arch: "amd64", CertSerial: "sd1", CertPEM: "pem"}, now)
	job := &types.Job{ID: "job_sd_clean", Family: types.FamilyCIDev, Name: "sd", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
	_ = srv.Store().CreateJob(job, now)
	l, _, _ := srv.Store().ClaimNextLease("wrk_sd", func(j *types.Job) bool { return j.ID == job.ID }, now)
	dest := filepath.Join(dataDir, "artifacts", job.ID)
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-sd"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, storage.PromotedMarker), []byte(fmt.Sprintf("job_id=%s\nlease_id=%d\n", job.ID, l.ID)), 0o644)
	m := &types.OutputManifest{JobID: job.ID, LeaseID: l.ID, Kind: "small_http", Entries: []types.ArtifactEntry{{Name: "a.txt", Kind: "small_http", RelPath: "a.txt", SizeBytes: 8, SHA256: "abc"}}}
	if _, err := srv.Store().BeginPromotion(l.ID, "wrk_sd", m, dest, nil, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().FinalizePromotion(l.ID, "wrk_sd", m, dest, now); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var closeOnce sync.Once
	unlock := func() { closeOnce.Do(func() { close(release) }) }
	defer unlock()

	srv2.cleanupSweepHook = func(jobID string) {
		if jobID == job.ID {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
		}
	}
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cleanupSweepHook")
	}

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer shortCancel()
	sdErr := srv2.Shutdown(shortCtx)
	if !errors.Is(sdErr, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded from Shutdown, got %v", sdErr)
	}
	select {
	case <-srv2.storeClosedDone:
		t.Fatal("expected SQLite store NOT to close while cleanup loop is still running")
	default:
	}

	unlock()
	select {
	case <-srv2.storeClosedDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for deferred store close after cleanup exited")
	}
}
