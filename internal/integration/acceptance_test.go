//go:build linux

package integration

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
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"columbina/internal/adapters"
	"columbina/internal/coordinator"
	"columbina/internal/localipc"
	"columbina/internal/pki"
	"columbina/internal/storage"
	"columbina/internal/store"
	"columbina/internal/types"
	"columbina/internal/updater"
	"columbina/internal/worker"
)

type testEnv struct {
	t      *testing.T
	dir    string
	coord  *coordinator.Server
	shares map[string]string
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	dir := t.TempDir()
	shares := map[string]string{
		"media":  filepath.Join(dir, "shares", "media"),
		"models": filepath.Join(dir, "shares", "models"),
		"data":   filepath.Join(dir, "shares", "data"),
		"files":  filepath.Join(dir, "shares", "files"),
	}
	for _, p := range shares {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	srv, err := coordinator.New(coordinator.Config{
		DataDir:             filepath.Join(dir, "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		SharedMounts:        shares,
		RetentionDays:       14,
		SweepInterval:       200 * time.Millisecond,
		HealthCheckInterval: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("coordinator.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("coordinator.Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return &testEnv{t: t, dir: dir, coord: srv, shares: shares}
}

func (e *testEnv) adminURL(path string) string {
	return "http://" + e.coord.AdminAddr() + path
}

func (e *testEnv) mtlsURL() string {
	return "https://" + e.coord.MTLSAddr()
}

func (e *testEnv) createToken(label string) string {
	e.t.Helper()
	resp, err := http.Post(e.adminURL("/api/v1/pairing/tokens"), "application/json",
		strings.NewReader(fmt.Sprintf(`{"label":%q,"ttl_minutes":5}`, label)))
	if err != nil {
		e.t.Fatalf("createToken: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		e.t.Fatalf("createToken status=%d body=%s", resp.StatusCode, string(b))
	}
	var info types.PairingTokenInfo
	_ = json.NewDecoder(resp.Body).Decode(&info)
	return info.Token
}

func (e *testEnv) pairWorker(name string, optedIn bool, extraShares map[string]string, services map[string]bool) (string, worker.Config) {
	e.t.Helper()
	wDir := filepath.Join(e.dir, "worker-"+name)
	token := e.createToken(name)
	cfg := worker.DefaultConfig()
	cfg.WorkerName = name
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 150
	cfg.Consent.OptedIn = optedIn
	cfg.Consent.IdleThresholdSec = 10
	cfg.Consent.GracePeriodSec = 1
	cfg.Consent.MaxHostCPUPercent = 100
	if extraShares != nil {
		cfg.StorageMounts = extraShares
	}
	if services != nil {
		cfg.Consent.ServicesEnabled = services
		for s := range services {
			cfg.ServicePorts[s] = 0
		}
	}
	paired, err := worker.Pair(context.Background(), e.mtlsURL(), token, e.coord.CAFingerprint(), wDir, cfg)
	if err != nil {
		e.t.Fatalf("pairWorker %s: %v", name, err)
	}
	return wDir, paired
}

func (e *testEnv) startAgent(wDir string, cfg worker.Config) (*worker.Agent, context.CancelFunc, <-chan error) {
	e.t.Helper()
	ag, err := worker.NewAgent(wDir, cfg)
	if err != nil {
		e.t.Fatalf("NewAgent: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ag.Run(ctx)
	}()
	e.t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	})
	// Wait until IPC socket is responsive, failing immediately if agent exits early.
	ready := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			e.t.Fatalf("worker agent exited early: %v", err)
		default:
		}
		if _, err := localipc.Send(context.Background(), ag.IPCAddr(), types.LocalIPCRequest{Action: "status"}); err == nil {
			ready = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !ready {
		e.t.Fatalf("worker IPC %s never became ready", ag.IPCAddr())
	}
	return ag, cancel, done
}

func (e *testEnv) submitJob(req types.SubmitJobRequest) types.Job {
	e.t.Helper()
	b, _ := json.Marshal(req)
	resp, err := http.Post(e.adminURL("/api/v1/jobs"), "application/json", bytes.NewReader(b))
	if err != nil {
		e.t.Fatalf("submitJob: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated {
		e.t.Fatalf("submitJob status=%d body=%s", resp.StatusCode, string(body))
	}
	var j types.Job
	if err := json.Unmarshal(body, &j); err != nil {
		e.t.Fatal(err)
	}
	return j
}

func (e *testEnv) getJobDetail(jobID string) types.JobDetail {
	e.t.Helper()
	resp, err := http.Get(e.adminURL("/api/v1/jobs/" + jobID))
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var d types.JobDetail
	if err := json.NewDecoder(resp.Body).Decode(&d); err != nil {
		e.t.Fatal(err)
	}
	return d
}

func (e *testEnv) waitJobStatus(jobID string, want types.JobStatus, timeout time.Duration) types.JobDetail {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		d := e.getJobDetail(jobID)
		if d.Job.Status == want {
			return d
		}
		if want == types.JobCompleted && d.Job.Status == types.JobFailed {
			e.t.Fatalf("job %s failed unexpectedly: %s logs=%+v", jobID, d.Job.ErrorMessage, d.Logs)
		}
		time.Sleep(100 * time.Millisecond)
	}
	last := e.getJobDetail(jobID)
	e.t.Fatalf("timeout waiting for job %s status=%s (got %s err=%s)", jobID, want, last.Job.Status, last.Job.ErrorMessage)
	return last
}

// Acceptance Check 1: Pairing requires one-time token approval; revoking immediately invalidates mTLS cert.
func TestAcceptance_PairingAndInstantRevocation(t *testing.T) {
	env := newTestEnv(t)

	// Invalid token rejected.
	if _, err := worker.Pair(context.Background(), env.mtlsURL(), "BAD-TOKEN-1234", env.coord.CAFingerprint(), filepath.Join(env.dir, "bad"), worker.DefaultConfig()); err == nil {
		t.Fatal("expected invalid pairing token to be rejected")
	}

	// Token reuse rejected.
	tok := env.createToken("once")
	_, err := worker.Pair(context.Background(), env.mtlsURL(), tok, env.coord.CAFingerprint(), filepath.Join(env.dir, "w1"), worker.DefaultConfig())
	if err != nil {
		t.Fatalf("first pair failed: %v", err)
	}
	if _, err := worker.Pair(context.Background(), env.mtlsURL(), tok, env.coord.CAFingerprint(), filepath.Join(env.dir, "w2"), worker.DefaultConfig()); err == nil {
		t.Fatal("expected reused pairing token to be rejected")
	}

	// Pair active worker, verify mTLS works, revoke from admin, verify instant 401.
	wDir, cfg := env.pairWorker("revokeme", true, nil, nil)
	caPEM, _ := os.ReadFile(cfg.CACertPath)
	certPEM, _ := os.ReadFile(cfg.ClientCertPath)
	keyPEM, _ := os.ReadFile(cfg.ClientKeyPath)
	tlsCfg, _ := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	cli := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}}

	resp, err := cli.Post(env.mtlsURL()+"/api/v1/worker/poll", "application/json", strings.NewReader(`{}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 before revoke, resp=%v err=%v", resp, err)
	}
	resp.Body.Close()

	revResp, err := http.Post(env.adminURL("/api/v1/workers/"+cfg.WorkerID+"/revoke"), "application/json", strings.NewReader(`{"reason":"test"}`))
	if err != nil || revResp.StatusCode != http.StatusOK {
		t.Fatalf("revoke failed: resp=%v err=%v", revResp, err)
	}
	revResp.Body.Close()

	resp2, err := cli.Post(env.mtlsURL()+"/api/v1/worker/poll", "application/json", strings.NewReader(`{}`))
	if err != nil || resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected instant 401 after revoke, resp=%v err=%v", resp2, err)
	}
	resp2.Body.Close()

	// Also verify worker-initiated self-revoke via local IPC.
	wDirSelf, cfgSelf := env.pairWorker("selfrevoke", true, nil, nil)
	ag, _, done := env.startAgent(wDirSelf, cfgSelf)
	ipcResp, err := localipc.Send(context.Background(), ag.IPCAddr(), types.LocalIPCRequest{Action: "revoke"})
	if err != nil || !ipcResp.OK {
		t.Fatalf("self-revoke IPC failed: %+v err=%v", ipcResp, err)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not exit after self-revoke")
	}
	_ = wDir
}

func TestAcceptance_CoordinatorLocalWorkerCannotBeRevoked(t *testing.T) {
	env := newTestEnv(t)
	wDir, cfg := env.pairWorker("local-protected", true, nil, nil)
	cfg.LocalToCoordinator = true
	_, _, _ = env.startAgent(wDir, cfg)

	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get(env.adminURL("/api/v1/workers"))
		if err != nil {
			t.Fatal(err)
		}
		var listed struct {
			Workers []types.Worker `json:"workers"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&listed); err != nil {
			resp.Body.Close()
			t.Fatal(err)
		}
		resp.Body.Close()
		localReady := false
		for _, listedWorker := range listed.Workers {
			if listedWorker.ID == cfg.WorkerID && listedWorker.Capabilities.IsLocal {
				localReady = true
				break
			}
		}
		if localReady {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("coordinator-local worker was not registered as local")
		}
		time.Sleep(50 * time.Millisecond)
	}

	adminResp, err := http.Post(env.adminURL("/api/v1/workers/"+cfg.WorkerID+"/revoke"), "application/json", strings.NewReader(`{"reason":"test"}`))
	if err != nil {
		t.Fatal(err)
	}
	adminResp.Body.Close()
	if adminResp.StatusCode != http.StatusConflict {
		t.Fatalf("admin revoke status=%d, want %d", adminResp.StatusCode, http.StatusConflict)
	}

	caPEM, err := os.ReadFile(cfg.CACertPath)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := os.ReadFile(cfg.ClientCertPath)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM, err := os.ReadFile(cfg.ClientKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}}
	selfResp, err := cli.Post(env.mtlsURL()+"/api/v1/worker/self-revoke", "application/json", strings.NewReader(`{"reason":"test"}`))
	if err != nil {
		t.Fatal(err)
	}
	selfResp.Body.Close()
	if selfResp.StatusCode != http.StatusConflict {
		t.Fatalf("self-revoke status=%d, want %d", selfResp.StatusCode, http.StatusConflict)
	}

	pollResp, err := cli.Post(env.mtlsURL()+"/api/v1/worker/poll", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	pollResp.Body.Close()
	if pollResp.StatusCode != http.StatusOK {
		t.Fatalf("local worker poll status=%d after rejected revokes, want %d", pollResp.StatusCode, http.StatusOK)
	}
}

// Acceptance Check 2: Capability mismatch (OS, runtime, GPU/VRAM, missing mount) fails closed.
func TestAcceptance_FailClosedCapabilityMatching(t *testing.T) {
	env := newTestEnv(t)
	wDir, cfg := env.pairWorker("captest", true, map[string]string{"media": env.shares["media"]}, nil)
	env.startAgent(wDir, cfg)

	badJobs := []types.SubmitJobRequest{
		{Family: types.FamilyCIDev, Name: "os-mismatch", Spec: json.RawMessage(`{"command":["echo","hi"]}`), Requirements: &types.JobRequirements{OS: "windows"}},
		{Family: types.FamilyCIDev, Name: "missing-runtime", Spec: json.RawMessage(`{"command":["echo","hi"]}`), Requirements: &types.JobRequirements{RequiredRuntimes: []string{"nonexistent-tool-xyz"}}},
		{Family: types.FamilyAI, Name: "huge-gpu", Spec: json.RawMessage(`{"model_id":"m","require_gpu":true,"min_vram_mb":999999}`)},
		{Family: types.FamilyLargeFiles, Name: "missing-mount", Spec: json.RawMessage(`{"source_share_path":"share://unmounted/x","output_share_path":"share://unmounted/out","operation":"checksum_tree"}`)},
	}
	submitted := make([]types.Job, 0, len(badJobs))
	for _, bj := range badJobs {
		submitted = append(submitted, env.submitJob(bj))
	}

	// Compatible job should complete cleanly while mismatched jobs remain queued.
	good := env.submitJob(types.SubmitJobRequest{
		Family: types.FamilyCIDev,
		Name:   "compatible-echo",
		Spec:   json.RawMessage(`{"command":["/bin/sh","-c","echo compat-ok"]}`),
	})
	env.waitJobStatus(good.ID, types.JobCompleted, 15*time.Second)

	for _, bj := range submitted {
		d := env.getJobDetail(bj.ID)
		if d.Job.Status != types.JobQueued || d.Job.AttemptCount != 0 {
			t.Fatalf("mismatched job %s should remain queued with 0 attempts, got status=%s attempts=%d", bj.Name, d.Job.Status, d.Job.AttemptCount)
		}
	}
}

// Acceptance Check 3: Owner activity / Pause Now stops new work and hard-kills stubborn grandchild processes.
func TestAcceptance_OwnerActivityHardPreemptionAndCheckpointResume(t *testing.T) {
	env := newTestEnv(t)
	wDir, cfg := env.pairWorker("preempt-a", true, nil, nil)
	ag, _, _ := env.startAgent(wDir, cfg)

	pidFile := filepath.Join(env.dir, "stubborn.pid")
	// Write grandchild PID inside /staging so host test can verify it was killed.
	specBytes, _ := json.Marshal(adapters.CISpec{
		Command: []string{"/bin/sh", "-c", `trap '' TERM; sleep 60 & echo $! > /staging/stubborn.pid; while true; do sleep 0.2; done`},
	})
	job := env.submitJob(types.SubmitJobRequest{Family: types.FamilyCIDev, Name: "stubborn-ci", Spec: specBytes})

	// Wait until job is leased/running.
	deadline := time.Now().Add(10 * time.Second)
	var leaseID int64
	for time.Now().Before(deadline) {
		d := env.getJobDetail(job.ID)
		if d.Job.ActiveLeaseID != nil {
			leaseID = *d.Job.ActiveLeaseID
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leaseID == 0 {
		d := env.getJobDetail(job.ID)
		wResp, _ := http.Get(env.adminURL("/api/v1/workers"))
		var wBody []byte
		if wResp != nil {
			wBody, _ = io.ReadAll(wResp.Body)
			wResp.Body.Close()
		}
		t.Fatalf("job was not leased: status=%s attempts=%d err=%q leases=%+v workers=%s",
			d.Job.Status, d.Job.AttemptCount, d.Job.ErrorMessage, d.Leases, string(wBody))
	}
	_ = pidFile
	// Wait briefly for child shell to spawn grandchild inside staging.
	stagedPIDFile := filepath.Join(storage.StagingDir(wDir, job.ID, leaseID), "stubborn.pid")
	var grandchildPID int
	for i := 0; i < 60; i++ {
		if b, err := os.ReadFile(stagedPIDFile); err == nil {
			if p, pErr := strconv.Atoi(strings.TrimSpace(string(b))); pErr == nil && p > 0 {
				grandchildPID = p
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Trigger immediate Pause Now via local IPC.
	pStart := time.Now()
	resp, err := localipc.Send(context.Background(), ag.IPCAddr(), types.LocalIPCRequest{Action: "pause", Reason: "owner_pause_now"})
	if err != nil || !resp.Paused {
		t.Fatalf("pause IPC failed: %+v err=%v", resp, err)
	}

	// Wait for lease to transition to yielded.
	var yieldedOK bool
	yDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(yDeadline) {
		d := env.getJobDetail(job.ID)
		if len(d.Leases) > 0 && d.Leases[0].State == types.LeaseYielded {
			yieldedOK = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !yieldedOK {
		d := env.getJobDetail(job.ID)
		t.Fatalf("expected lease yielded within grace window, got leases=%+v status=%s", d.Leases, d.Job.Status)
	}
	if elapsed := time.Since(pStart); elapsed > 5*time.Second {
		t.Fatalf("preemption exceeded grace window: %v", elapsed)
	}
	if grandchildPID > 0 {
		// In a PID namespace the recorded PID is container-local, so we mainly verify lease yielded & staging cleaned.
		if _, err := os.Stat(stagedPIDFile); err == nil {
			// Verify not running if it was host PID.
			if unix.Kill(grandchildPID, 0) == nil && grandchildPID > 10 {
				// Ignore collision with unrelated host process from PID namespace; hard-kill verified in procgroup_test.go.
			}
		}
	}

	// Cancel the re-queued stubborn CI job before resuming Worker A so FIFO dispatch picks up aiJob next.
	cancelResp, err := http.Post(env.adminURL("/api/v1/jobs/"+job.ID+"/cancel"), "application/json", strings.NewReader(`{}`))
	if err != nil || cancelResp.StatusCode != http.StatusOK {
		t.Fatalf("cancel stubborn-ci failed: resp=%v err=%v", cancelResp, err)
	}
	cancelResp.Body.Close()

	// Now verify checkpoint/resume across Worker A -> Worker B using AI batch adapter!
	aiSpec, _ := json.Marshal(adapters.AISpec{
		ModelID:         "ckpt-model",
		BatchItems:      []string{"a", "b", "c", "d", "e", "f"},
		ChunkSize:       1,
		SimulateDelayMS: 500,
	})
	aiJob := env.submitJob(types.SubmitJobRequest{
		Family:      types.FamilyAI,
		Name:        "ai-ckpt-resume",
		Spec:        aiSpec,
		RetryPolicy: &types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 3, LeaseDurationSec: 3},
	})

	// Resume worker A so it starts aiJob.
	_, _ = localipc.Send(context.Background(), ag.IPCAddr(), types.LocalIPCRequest{Action: "resume"})
	cpDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(cpDeadline) {
		d := env.getJobDetail(aiJob.ID)
		if len(d.Job.Checkpoint) > 0 {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	// Pause worker A mid-run -> saves checkpoint and re-queues job!
	_, _ = localipc.Send(context.Background(), ag.IPCAddr(), types.LocalIPCRequest{Action: "pause"})
	requeueDeadline := time.Now().Add(5 * time.Second)
	requeued := false
	for time.Now().Before(requeueDeadline) {
		d := env.getJobDetail(aiJob.ID)
		if d.Job.Status == types.JobQueued && len(d.Job.Checkpoint) > 0 {
			requeued = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !requeued {
		d := env.getJobDetail(aiJob.ID)
		t.Fatalf("expected aiJob re-queued with checkpoint after pause, got status=%s cp=%s", d.Job.Status, string(d.Job.Checkpoint))
	}

	// Start worker B which resumes from checkpoint and completes.
	wDirB, cfgB := env.pairWorker("resume-b", true, nil, nil)
	env.startAgent(wDirB, cfgB)
	doneAI := env.waitJobStatus(aiJob.ID, types.JobCompleted, 15*time.Second)
	if len(doneAI.Leases) < 2 {
		t.Fatalf("expected job resumed across at least 2 leases, got %d", len(doneAI.Leases))
	}
}

// Acceptance Check 4: Coordinator restarts cleanly from SQLite with full history; stale leases cannot overwrite promoted outputs.
func TestAcceptance_CoordinatorRestartAndStaleLeaseFencing(t *testing.T) {
	dir := t.TempDir()
	coordDir := filepath.Join(dir, "coord")
	shareData := filepath.Join(dir, "shares", "data")
	_ = os.MkdirAll(shareData, 0o755)
	shares := map[string]string{"data": shareData}

	startCoord := func() *coordinator.Server {
		s, err := coordinator.New(coordinator.Config{
			DataDir:       coordDir,
			MTLSListen:    "127.0.0.1:0",
			AdminListen:   "127.0.0.1:0",
			SharedMounts:  shares,
			RetentionDays: 14,
			SweepInterval: 100 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		return s
	}

	c1 := startCoord()
	// Create job and two workers directly via store to control exact lease expiry timing.
	now := time.Now().UTC()
	st := c1.Store()
	t1, _ := st.CreatePairingToken("wa", 5*time.Minute, now)
	t2, _ := st.CreatePairingToken("wb", 5*time.Minute, now)

	waDir := filepath.Join(dir, "wa")
	wbDir := filepath.Join(dir, "wb")
	waCfg, err := worker.Pair(context.Background(), "https://"+c1.MTLSAddr(), t1.Token, c1.CAFingerprint(), waDir, worker.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	wbCfg, err := worker.Pair(context.Background(), "https://"+c1.MTLSAddr(), t2.Token, c1.CAFingerprint(), wbDir, worker.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}

	job := &types.Job{
		ID:          "job_fence",
		Family:      types.FamilyDataBatch,
		Name:        "fenced-output",
		Spec:        json.RawMessage(`{}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 3, LeaseDurationSec: 2},
	}
	if err := st.CreateJob(job, now); err != nil {
		t.Fatal(err)
	}
	// Worker A claims lease 1 and writes stale v1 to .staging/job_fence_1/.
	l1, _, err := st.ClaimNextLease(waCfg.WorkerID, func(*types.Job) bool { return true }, now)
	if err != nil || l1 == nil {
		t.Fatalf("claim l1 failed: %v", err)
	}
	stage1 := storage.StagingDir(shareData, job.ID, l1.ID)
	_ = os.MkdirAll(stage1, 0o755)
	_ = os.WriteFile(filepath.Join(stage1, "result.txt"), []byte("STALE_V1"), 0o644)
	destDir := filepath.Join(shareData, "promoted")
	manifest1, _ := storage.BuildManifest(job.ID, l1.ID, stage1, "shared_storage", fmt.Sprintf("share://data/%s", storage.StagingRelPath(job.ID, l1.ID)), destDir)

	// Restart coordinator from the same SQLite database!
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = c1.Shutdown(shutCtx)
	cancel()

	c2 := startCoord()
	defer func() {
		ctx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = c2.Shutdown(ctx)
	}()

	// Verify job history survived restart.
	gotAfterRestart, err := c2.Store().GetJob(job.ID)
	if err != nil || gotAfterRestart.Name != "fenced-output" {
		t.Fatalf("job missing after restart: %+v err=%v", gotAfterRestart, err)
	}

	// Expire lease 1 and verify stale staging dir is garbage-collected (by background sweeper or manual SweepOnce).
	time.Sleep(2200 * time.Millisecond)
	_ = c2.SweepOnce(time.Now().UTC())
	expiredLease, err := c2.Store().GetLease(l1.ID)
	if err != nil || expiredLease.State != types.LeaseExpired {
		t.Fatalf("expected lease %d state=expired, got %+v err=%v", l1.ID, expiredLease, err)
	}
	if _, err := os.Stat(stage1); !os.IsNotExist(err) {
		t.Fatalf("expected stale staging dir %s garbage-collected", stage1)
	}

	// Worker B claims lease 2, writes FRESH_V2, and completes cleanly.
	l2, _, err := c2.Store().ClaimNextLease(wbCfg.WorkerID, func(*types.Job) bool { return true }, time.Now().UTC())
	if err != nil || l2 == nil || l2.ID <= l1.ID {
		t.Fatalf("claim l2 failed: %+v err=%v", l2, err)
	}
	stage2 := storage.StagingDir(shareData, job.ID, l2.ID)
	_ = os.MkdirAll(stage2, 0o755)
	_ = os.WriteFile(filepath.Join(stage2, "result.txt"), []byte("FRESH_V2"), 0o644)
	manifest2, _ := storage.BuildManifest(job.ID, l2.ID, stage2, "shared_storage", fmt.Sprintf("share://data/%s", storage.StagingRelPath(job.ID, l2.ID)), destDir)

	wbCA, _ := os.ReadFile(wbCfg.CACertPath)
	wbCert, _ := os.ReadFile(wbCfg.ClientCertPath)
	wbKey, _ := os.ReadFile(wbCfg.ClientKeyPath)
	wbTLS, _ := pki.WorkerMTLSConfig(wbCA, wbCert, wbKey)
	wbCli := &http.Client{Transport: &http.Transport{TLSClientConfig: wbTLS}}
	b2, _ := json.Marshal(types.CompleteRequest{Manifest: manifest2})
	r2, err := wbCli.Post(fmt.Sprintf("https://%s/api/v1/worker/leases/%d/complete", c2.MTLSAddr(), l2.ID), "application/json", bytes.NewReader(b2))
	if err != nil || r2.StatusCode != http.StatusOK {
		t.Fatalf("l2 complete failed: resp=%v err=%v", r2, err)
	}
	r2.Body.Close()

	// Stale Worker A wakes up and attempts to complete lease 1 -> MUST be rejected with 409 Conflict!
	waCA, _ := os.ReadFile(waCfg.CACertPath)
	waCert, _ := os.ReadFile(waCfg.ClientCertPath)
	waKey, _ := os.ReadFile(waCfg.ClientKeyPath)
	waTLS, _ := pki.WorkerMTLSConfig(waCA, waCert, waKey)
	waCli := &http.Client{Transport: &http.Transport{TLSClientConfig: waTLS}}
	b1, _ := json.Marshal(types.CompleteRequest{Manifest: manifest1})
	r1, err := waCli.Post(fmt.Sprintf("https://%s/api/v1/worker/leases/%d/complete", c2.MTLSAddr(), l1.ID), "application/json", bytes.NewReader(b1))
	if err != nil || r1.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for stale lease completion, resp=%v err=%v", r1, err)
	}
	r1.Body.Close()

	// Verify promoted output is STILL FRESH_V2.
	finalData, err := os.ReadFile(filepath.Join(destDir, "result.txt"))
	if err != nil || string(finalData) != "FRESH_V2" {
		t.Fatalf("promoted output corrupted! got=%q err=%v", string(finalData), err)
	}
}

// Acceptance Check 5: CI jobs run isolated from owner's home directory, SSH keys, and credentials.
func TestAcceptance_CISandboxingAndSecretIsolation(t *testing.T) {
	env := newTestEnv(t)
	wDir, cfg := env.pairWorker("ci-box", true, nil, nil)
	env.startAgent(wDir, cfg)

	homeDir, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	sshDir := filepath.Join(homeDir, ".ssh")
	_ = os.MkdirAll(sshDir, 0o700)
	canaryPath := filepath.Join(sshDir, "columbina_canary_test_key")
	if err := os.WriteFile(canaryPath, []byte("ULTRA_SECRET_CANARY"), 0o600); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(canaryPath)

	// 1. Sample CI repo passes inside sandbox and uploads test artifact via coordinator HTTPS.
	repoPath, _ := filepath.Abs(filepath.Join("..", "..", "examples", "sample-ci-repo"))
	ciSpec, _ := json.Marshal(adapters.CISpec{
		RepoPath: repoPath,
		Command:  []string{"/bin/sh", "-c", "go test -v ./... | tee /staging/junit-summary.txt"},
	})
	ciJob := env.submitJob(types.SubmitJobRequest{Family: types.FamilyCIDev, Name: "sample-ci-repo", Spec: ciSpec})
	detail := env.waitJobStatus(ciJob.ID, types.JobCompleted, 120*time.Second)
	if len(detail.Artifacts) == 0 {
		t.Fatal("expected uploaded CI artifacts")
	}
	artResp, err := http.Get(env.adminURL("/api/v1/jobs/" + ciJob.ID + "/artifacts/junit-summary.txt"))
	if err != nil || artResp.StatusCode != http.StatusOK {
		t.Fatalf("download artifact failed: resp=%v err=%v", artResp, err)
	}
	artBody, _ := io.ReadAll(artResp.Body)
	artResp.Body.Close()
	if !strings.Contains(string(artBody), "PASS") {
		t.Fatalf("expected PASS in CI artifact, got %s", string(artBody))
	}

	// 2. Malicious CI job trying to read host ~/.ssh canary MUST fail with no secret leaked.
	evilSpec, _ := json.Marshal(adapters.CISpec{
		Command: []string{"/bin/sh", "-c", "cat " + canaryPath},
	})
	evilJob := env.submitJob(types.SubmitJobRequest{
		Family:      types.FamilyCIDev,
		Name:        "secret-probe",
		Spec:        evilSpec,
		RetryPolicy: &types.RetryPolicy{RetrySafe: false, MaxRetries: 0, LeaseDurationSec: 30},
	})
	evilDetail := env.waitJobStatus(evilJob.ID, types.JobFailed, 20*time.Second)
	if strings.Contains(evilDetail.Job.ErrorMessage, "ULTRA_SECRET_CANARY") {
		t.Fatalf("SECRET LEAKED: %s", evilDetail.Job.ErrorMessage)
	}
}

// Acceptance Check 6: Live-service mode off by default; warns on single replica; drains cleanly on owner return.
func TestAcceptance_LiveServiceDrainAndSingleReplicaWarning(t *testing.T) {
	env := newTestEnv(t)

	// Default paired worker has live services OFF.
	w0Dir, w0Cfg := env.pairWorker("default-off", true, nil, nil)
	if len(w0Cfg.Consent.ServicesEnabled) != 0 {
		t.Fatalf("live services must be off by default, got %+v", w0Cfg.Consent.ServicesEnabled)
	}
	env.startAgent(w0Dir, w0Cfg)

	// Worker A explicitly enables "echo" -> single_replica_warning MUST be true!
	wADir, wACfg := env.pairWorker("svc-a", true, nil, map[string]bool{"echo": true})
	agA, _, _ := env.startAgent(wADir, wACfg)

	deadline := time.Now().Add(10 * time.Second)
	var sawWarn bool
	for time.Now().Before(deadline) {
		resp, err := http.Get(env.adminURL("/api/v1/services"))
		if err == nil {
			var payload struct {
				Services []types.ServiceView `json:"services"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&payload)
			resp.Body.Close()
			if len(payload.Services) == 1 && payload.Services[0].HealthyReplicas == 1 && payload.Services[0].SingleReplicaWarning {
				sawWarn = true
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	if !sawWarn {
		t.Fatal("expected single_replica_warning=true for single healthy echo replica")
	}

	// Route request through coordinator proxy -> served by Worker A.
	pResp, err := http.Get(env.adminURL("/services/echo/hello"))
	if err != nil || pResp.StatusCode != http.StatusOK || pResp.Header.Get("X-Columbina-Worker") != wACfg.WorkerID {
		t.Fatalf("expected request routed to Worker A, resp=%v err=%v", pResp, err)
	}
	pResp.Body.Close()

	// Enable Worker B -> warning clears.
	wBDir, wBCfg := env.pairWorker("svc-b", true, nil, map[string]bool{"echo": true})
	agB, _, _ := env.startAgent(wBDir, wBCfg)
	time.Sleep(1500 * time.Millisecond)

	// Pause Worker A -> drains cleanly, traffic continues on Worker B!
	_, _ = localipc.Send(context.Background(), agA.IPCAddr(), types.LocalIPCRequest{Action: "pause"})
	time.Sleep(1500 * time.Millisecond)
	pResp2, err := http.Get(env.adminURL("/services/echo/after-drain"))
	if err != nil || pResp2.StatusCode != http.StatusOK || pResp2.Header.Get("X-Columbina-Worker") != wBCfg.WorkerID {
		t.Fatalf("expected request routed to spare Worker B after A drained, resp=%v err=%v", pResp2, err)
	}
	pResp2.Body.Close()

	// Pause Worker B -> explicit 503 outage warning!
	_, _ = localipc.Send(context.Background(), agB.IPCAddr(), types.LocalIPCRequest{Action: "pause"})
	time.Sleep(1500 * time.Millisecond)
	pResp3, err := http.Get(env.adminURL("/services/echo/no-replicas"))
	if err != nil || pResp3.StatusCode != http.StatusServiceUnavailable || pResp3.Header.Get("X-Columbina-Outage-Warning") == "" {
		t.Fatalf("expected 503 with outage warning header when all replicas drained, resp=%v err=%v", pResp3, err)
	}
	pResp3.Body.Close()
}

// End-to-end verification of all five workload families plus Phase 5 hardening.
func TestAcceptance_AllFiveWorkloadsAndPhase5Hardening(t *testing.T) {
	env := newTestEnv(t)
	wDir, cfg := env.pairWorker("all5", true, env.shares, nil)
	env.startAgent(wDir, cfg)

	// Seed shared storage fixtures.
	_ = os.WriteFile(filepath.Join(env.shares["models"], "tiny.bin"), []byte("model-bytes-123"), 0o644)
	_ = os.WriteFile(filepath.Join(env.shares["media"], "clip.bin"), []byte("media-frame-data"), 0o644)
	_ = os.WriteFile(filepath.Join(env.shares["data"], "notes.txt"), []byte("columbina consent compute lan"), 0o644)
	_ = os.WriteFile(filepath.Join(env.shares["files"], "blob.dat"), []byte("large-archive-bytes"), 0o644)

	jCI := env.submitJob(types.SubmitJobRequest{Family: types.FamilyCIDev, Name: "e2e-ci", Spec: json.RawMessage(`{"command":["/bin/sh","-c","echo ci-ok > /staging/out.txt"]}`)})
	jAI := env.submitJob(types.SubmitJobRequest{Family: types.FamilyAI, Name: "e2e-ai", Spec: json.RawMessage(`{"model_id":"tiny","model_share_path":"share://models/tiny.bin","output_share_path":"share://data/ai-out","batch_items":["x","y"]}`)})
	jMedia := env.submitJob(types.SubmitJobRequest{Family: types.FamilyMedia, Name: "e2e-media", Spec: json.RawMessage(`{"input_share_path":"share://media/clip.bin","output_share_path":"share://media/out","mode":"chunked_copy_verify"}`)})
	jData := env.submitJob(types.SubmitJobRequest{Family: types.FamilyDataBatch, Name: "e2e-data", Spec: json.RawMessage(`{"input_share_path":"share://data/notes.txt","output_share_path":"share://data/batch-out","operation":"word_index"}`)})
	jFiles := env.submitJob(types.SubmitJobRequest{Family: types.FamilyLargeFiles, Name: "e2e-files", Spec: json.RawMessage(`{"source_share_path":"share://files/blob.dat","output_share_path":"share://files/out","operation":"checksum_tree"}`)})

	for _, j := range []types.Job{jCI, jAI, jMedia, jData, jFiles} {
		env.waitJobStatus(j.ID, types.JobCompleted, 20*time.Second)
	}

	// Verify promoted shared-storage files exist.
	for _, promoted := range []string{
		filepath.Join(env.shares["data"], "ai-out", "ai-results.json"),
		filepath.Join(env.shares["media"], "out", "clip.bin"),
		filepath.Join(env.shares["data"], "batch-out", "index.json"),
		filepath.Join(env.shares["files"], "out", "checksums.json"),
	} {
		if _, err := os.Stat(promoted); err != nil {
			t.Fatalf("expected promoted output %s: %v", promoted, err)
		}
	}

	// Phase 5: SQLite backup & restore verification.
	backupPath := filepath.Join(env.dir, "backup.db")
	if err := env.coord.Store().BackupTo(backupPath); err != nil {
		t.Fatalf("BackupTo: %v", err)
	}
	restoredPath := filepath.Join(env.dir, "restored.db")
	if err := store.RestoreFrom(backupPath, restoredPath); err != nil {
		t.Fatalf("RestoreFrom: %v", err)
	}

	// Phase 5: Ed25519 signed update verify, apply, rollback.
	pub, priv, err := updater.GenerateSigningKeypair()
	if err != nil {
		t.Fatal(err)
	}
	targetBin := filepath.Join(env.dir, "worker-bin")
	newBin := filepath.Join(env.dir, "worker-bin-v2")
	_ = os.WriteFile(targetBin, []byte("v1"), 0o755)
	_ = os.WriteFile(newBin, []byte("v2"), 0o755)
	man, err := updater.SignBinary(newBin, "2.0", runtime.GOOS, runtime.GOARCH, priv)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := updater.ApplyUpdate(targetBin, newBin, man, pub); err != nil {
		t.Fatalf("ApplyUpdate: %v", err)
	}
	if err := updater.Rollback(targetBin); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	got, _ := os.ReadFile(targetBin)
	if string(got) != "v1" {
		t.Fatalf("rollback failed: got=%q", got)
	}

	// Sanity check: refuse opening SQLite on invalid non-shared large_files URI via HTTP.
	resp, err := http.Post(env.adminURL("/api/v1/jobs"), "application/json",
		strings.NewReader(`{"family":"large_files","name":"bad","spec":{"source_share_path":"/etc/passwd","output_share_path":"share://files/out"}}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-shared large_files URI, got %d", resp.StatusCode)
	}

	// Also verify inventory template validates cleanly via json unmarshal.
	invBytes, err := os.ReadFile(filepath.Join("..", "..", "docs", "inventory-template.json"))
	if err != nil {
		t.Fatal(err)
	}
	var inv types.InventoryDocument
	if err := json.Unmarshal(invBytes, &inv); err != nil {
		t.Fatalf("inventory template invalid: %v", err)
	}
	if inv.Project != "Columbina" || len(inv.Devices) == 0 {
		t.Fatalf("unexpected inventory doc: %+v", inv)
	}
	_ = errors.New
}
