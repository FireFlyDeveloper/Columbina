package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
		SweepInterval:       time.Second,
		HealthCheckInterval: time.Second,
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
			time.Sleep(2600 * time.Millisecond)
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

	// Submit a job with a 2s lease while the artifact upload takes 2.6s.
	job := &types.Job{
		ID:          "job_slow_upload",
		Family:      types.FamilyAI,
		Adapter:     string(types.FamilyAI),
		Name:        "slow-upload",
		Spec:        json.RawMessage(`{"batch_items":["x"],"chunk_size":1}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 0, LeaseDurationSec: 2},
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
		SweepInterval:       time.Second,
		HealthCheckInterval: time.Second,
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
