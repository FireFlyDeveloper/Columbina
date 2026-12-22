package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"columbina/internal/types"
	"columbina/internal/worker"
)

func startRoutingCoordinator(t *testing.T, policy types.ExecutionPolicy, fallback time.Duration, localEnabled bool) *Server {
	t.Helper()
	srv, err := New(Config{
		DataDir:             filepath.Join(t.TempDir(), "coord"),
		MTLSListen:          "127.0.0.1:0",
		AdminListen:         "127.0.0.1:0",
		RetentionDays:       14,
		SweepInterval:       200 * time.Millisecond,
		HealthCheckInterval: 500 * time.Millisecond,
		StaleWorkerAfter:    15 * time.Second,
		ExecutionPolicy:     policy,
		RemoteFallbackWait:  fallback,
		RemoteFallbackSet:   true,
		LocalWorkerEnabled:       localEnabled,
		LocalWorkerCPUCap:        50,
		LocalWorkerMemoryMB:      1024,
		LocalWorkerMaxCPUPercent: 100,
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
	return srv
}

func pairTestRemoteWorker(t *testing.T, srv *Server, name string, paused bool) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	tokResp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/pairing/tokens", "application/json",
		strings.NewReader(fmt.Sprintf(`{"label":%q,"ttl_minutes":5}`, name)))
	if err != nil {
		t.Fatalf("create token: %v", err)
	}
	defer tokResp.Body.Close()
	var info types.PairingTokenInfo
	_ = json.NewDecoder(tokResp.Body).Decode(&info)

	wDir := filepath.Join(t.TempDir(), "remote-"+name)
	cfg := worker.DefaultConfig()
	cfg.WorkerName = name
	cfg.AssumeIdle = true
	cfg.HeartbeatIntervalSec = 1
	cfg.PollIntervalMS = 100
	cfg.Consent.OptedIn = true
	cfg.Consent.Paused = paused
	cfg.Consent.IdleThresholdSec = 10
	cfg.Consent.MaxHostCPUPercent = 100
	paired, err := worker.Pair(context.Background(), "https://"+srv.MTLSAddr(), info.Token, srv.CAFingerprint(), wDir, cfg)
	if err != nil {
		t.Fatalf("worker.Pair: %v", err)
	}
	ag, err := worker.NewAgent(wDir, paired)
	if err != nil {
		t.Fatalf("worker.NewAgent: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ag.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	})
	return paired.WorkerID, cancel, done
}

func waitForWorkers(t *testing.T, srv *Server, check func([]types.Worker) bool) []types.Worker {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		ws, err := srv.Store().ListWorkers()
		if err == nil && check(ws) {
			return ws
		}
		time.Sleep(80 * time.Millisecond)
	}
	ws, _ := srv.Store().ListWorkers()
	t.Fatalf("timed out waiting for workers condition; current=%+v", ws)
	return nil
}

func submitSimpleJob(t *testing.T, srv *Server, name string, reqs *types.JobRequirements) *types.Job {
	t.Helper()
	payload := types.SubmitJobRequest{
		Family:       types.FamilyCIDev,
		Name:         name,
		Spec:         json.RawMessage(`{"command":["sh","-c","echo routing-ok"]}`),
		Requirements: reqs,
	}
	b, _ := json.Marshal(payload)
	resp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/jobs", "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("submit job: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("submit job status=%d body=%s", resp.StatusCode, string(raw))
	}
	var job types.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatalf("decode job: %v", err)
	}
	return &job
}

func waitForJobTerminal(t *testing.T, srv *Server, jobID string, timeout time.Duration) *types.JobDetail {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		detail, err := srv.Store().GetJobDetail(jobID)
		if err == nil {
			switch detail.Job.Status {
			case types.JobCompleted, types.JobFailed, types.JobCanceled:
				return detail
			}
		}
		time.Sleep(80 * time.Millisecond)
	}
	detail, _ := srv.Store().GetJobDetail(jobID)
	t.Fatalf("timed out waiting for job %s; last=%+v", jobID, detail)
	return nil
}

func TestRoutingPreferRemoteNoRemotesRunsLocallyImmediately(t *testing.T) {
	srv := startRoutingCoordinator(t, types.PolicyPreferRemote, 15*time.Second, true)

	// Confirm status exposes routing fields.
	stResp, err := http.Get("http://" + srv.AdminAddr() + "/api/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	defer stResp.Body.Close()
	var st types.ClusterStatus
	if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if st.ExecutionPolicy != types.PolicyPreferRemote || st.RemoteFallbackSec != 15 || !st.LocalWorkerEnabled {
		t.Fatalf("unexpected cluster status routing fields: %+v", st)
	}

	ws := waitForWorkers(t, srv, func(list []types.Worker) bool {
		return len(list) == 1 && list[0].Capabilities.IsLocal && list[0].Status == types.WorkerIdle
	})
	if ws[0].Consent.GPUPolicy != types.GPUPolicyAlways {
		t.Fatalf("local worker GPU policy = %q, want always for coordinator-local availability", ws[0].Consent.GPUPolicy)
	}
	localID := ws[0].ID

	start := time.Now()
	job := submitSimpleJob(t, srv, "no-remote-fallback", nil)
	detail := waitForJobTerminal(t, srv, job.ID, 6*time.Second)
	elapsed := time.Since(start)
	if detail.Job.Status != types.JobCompleted {
		t.Fatalf("expected completed, got %s err=%s", detail.Job.Status, detail.Job.ErrorMessage)
	}
	if len(detail.Leases) == 0 || detail.Leases[len(detail.Leases)-1].WorkerID != localID {
		t.Fatalf("expected local worker %s to run job, got leases=%+v", localID, detail.Leases)
	}
	if elapsed > 6*time.Second {
		t.Fatalf("expected immediate fallback, took %v", elapsed)
	}
}

func TestRoutingPreferRemoteDispatchesToIdleRemote(t *testing.T) {
	srv := startRoutingCoordinator(t, types.PolicyPreferRemote, 15*time.Second, true)
	remoteID, _, _ := pairTestRemoteWorker(t, srv, "remote-idle", false)

	var localID string
	waitForWorkers(t, srv, func(list []types.Worker) bool {
		var hasLocal, hasRemote bool
		for _, w := range list {
			if w.Capabilities.IsLocal && w.Status == types.WorkerIdle {
				localID = w.ID
				hasLocal = true
			}
			if w.ID == remoteID && !w.Capabilities.IsLocal && w.Status == types.WorkerIdle {
				hasRemote = true
			}
		}
		return hasLocal && hasRemote
	})

	job := submitSimpleJob(t, srv, "prefer-remote-idle", nil)
	detail := waitForJobTerminal(t, srv, job.ID, 6*time.Second)
	if detail.Job.Status != types.JobCompleted {
		t.Fatalf("expected completed, got %s err=%s", detail.Job.Status, detail.Job.ErrorMessage)
	}
	last := detail.Leases[len(detail.Leases)-1]
	if last.WorkerID != remoteID || last.WorkerID == localID {
		t.Fatalf("expected remote worker %s, got %s", remoteID, last.WorkerID)
	}
}

func TestRoutingPreferRemoteFallsBackWhenRemotePaused(t *testing.T) {
	srv := startRoutingCoordinator(t, types.PolicyPreferRemote, 1*time.Second, true)
	remoteID, _, _ := pairTestRemoteWorker(t, srv, "remote-paused", true)

	var localID string
	waitForWorkers(t, srv, func(list []types.Worker) bool {
		var hasLocal, hasRemote bool
		for _, w := range list {
			if w.Capabilities.IsLocal && w.Status == types.WorkerIdle {
				localID = w.ID
				hasLocal = true
			}
			if w.ID == remoteID && w.Status == types.WorkerPaused && w.Consent.OptedIn {
				hasRemote = true
			}
		}
		return hasLocal && hasRemote
	})

	job := submitSimpleJob(t, srv, "fallback-paused-remote", nil)
	time.Sleep(450 * time.Millisecond)
	early, err := srv.Store().GetJobDetail(job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if early.Job.Status != types.JobQueued {
		t.Fatalf("expected job to stay queued during 1s fallback window, got %s", early.Job.Status)
	}

	detail := waitForJobTerminal(t, srv, job.ID, 6*time.Second)
	if detail.Job.Status != types.JobCompleted {
		t.Fatalf("expected completed after fallback, got %s err=%s", detail.Job.Status, detail.Job.ErrorMessage)
	}
	if detail.Leases[len(detail.Leases)-1].WorkerID != localID {
		t.Fatalf("expected local worker %s after fallback, got %+v", localID, detail.Leases)
	}
}

func TestRoutingRemoteOnlyNeverUsesLocal(t *testing.T) {
	srv := startRoutingCoordinator(t, types.PolicyPreferRemote, 0, true)

	waitForWorkers(t, srv, func(list []types.Worker) bool {
		return len(list) == 1 && list[0].Capabilities.IsLocal && list[0].Status == types.WorkerIdle
	})

	job := submitSimpleJob(t, srv, "remote-only-hold", &types.JobRequirements{
		ExecutionPolicy: types.PolicyRemoteOnly,
	})
	time.Sleep(1200 * time.Millisecond)
	detail, err := srv.Store().GetJobDetail(job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if detail.Job.Status != types.JobQueued || len(detail.Leases) != 0 {
		t.Fatalf("expected remote_only job to stay queued with no leases, got status=%s leases=%d", detail.Job.Status, len(detail.Leases))
	}
}

func TestRoutingPreferRemoteOverflowsImmediatelyToLocalWhenRemoteBusy(t *testing.T) {
	srv := startRoutingCoordinator(t, types.PolicyPreferRemote, 15*time.Second, true)
	remoteID, _, _ := pairTestRemoteWorker(t, srv, "remote-busy", false)

	var localID string
	waitForWorkers(t, srv, func(list []types.Worker) bool {
		var hasLocal, hasRemote bool
		for _, w := range list {
			if w.Capabilities.IsLocal && w.Status == types.WorkerIdle {
				localID = w.ID
				hasLocal = true
			}
			if w.ID == remoteID && !w.Capabilities.IsLocal && w.Status == types.WorkerIdle {
				hasRemote = true
			}
		}
		return hasLocal && hasRemote
	})

	// Submit a 4s job; the idle remote worker claims it immediately.
	slowPayload := types.SubmitJobRequest{
		Family: types.FamilyCIDev,
		Name:   "remote-occupy",
		Spec:   json.RawMessage(`{"command":["sh","-c","sleep 4 && echo remote-done"]}`),
	}
	b, _ := json.Marshal(slowPayload)
	resp, err := http.Post("http://"+srv.AdminAddr()+"/api/v1/jobs", "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("submit job1: %v", err)
	}
	var job1 types.Job
	_ = json.NewDecoder(resp.Body).Decode(&job1)
	resp.Body.Close()

	claimDeadline := time.Now().Add(5 * time.Second)
	var claimedByRemote bool
	for time.Now().Before(claimDeadline) {
		detail, err := srv.Store().GetJobDetail(job1.ID)
		if err == nil && len(detail.Leases) > 0 && detail.Leases[len(detail.Leases)-1].WorkerID == remoteID {
			claimedByRemote = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !claimedByRemote {
		t.Fatalf("expected job1 to be claimed by remote worker %s", remoteID)
	}

	// Submit job2 while job1 is running on remote; local MUST overflow immediately (< 3s, well under 15s fallback).
	start2 := time.Now()
	job2 := submitSimpleJob(t, srv, "overflow-fast", nil)
	d2 := waitForJobTerminal(t, srv, job2.ID, 5*time.Second)
	elapsed2 := time.Since(start2)
	if d2.Job.Status != types.JobCompleted {
		t.Fatalf("expected job2 completed, got %s err=%s", d2.Job.Status, d2.Job.ErrorMessage)
	}
	if len(d2.Leases) == 0 || d2.Leases[len(d2.Leases)-1].WorkerID != localID {
		t.Fatalf("expected job2 to overflow immediately to local worker %s, got leases=%+v", localID, d2.Leases)
	}
	if elapsed2 >= 10*time.Second {
		t.Fatalf("expected immediate overflow without 15s wait, took %v", elapsed2)
	}

	d1 := waitForJobTerminal(t, srv, job1.ID, 10*time.Second)
	if d1.Job.Status != types.JobCompleted || d1.Leases[len(d1.Leases)-1].WorkerID != remoteID {
		t.Fatalf("expected job1 completed on remote %s, got status=%s leases=%+v", remoteID, d1.Job.Status, d1.Leases)
	}
}
