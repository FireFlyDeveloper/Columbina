package coordinator

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"columbina/internal/scheduler"
	"columbina/internal/types"
)

func TestCoordinatorPollClaimsUpToSlotsAndReportsFreshCounters(t *testing.T) {
	srv := startRoutingCoordinator(t, types.PolicyPreferRemote, time.Second, false)
	now := time.Now().UTC()
	token, err := srv.Store().CreatePairingToken("slot-test", time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	worker := &types.Worker{
		ID: "slot-worker", Name: "slot-worker", Hostname: "test", OS: "linux", Arch: "amd64",
		Status: types.WorkerIdle, CertSerial: "slot-test-serial", CertPEM: "test",
		Consent:      types.ConsentConfig{OptedIn: true, MaxConcurrentJobs: 2, GPUPolicy: types.GPUPolicyIdleOnly},
		Capabilities: types.CapabilityRecord{OS: "linux", Arch: "amd64", CPUCores: 8, RAMMB: 8192, FreeDiskMB: 8192},
		Idle:         types.IdleSnapshot{IsIdle: true}, LastSeenAt: &now,
	}
	if err := srv.Store().ConsumePairingTokenAndCreateWorker(token.Token, worker, now); err != nil {
		t.Fatal(err)
	}
	if err := srv.Store().UpdateWorkerHeartbeat(worker.ID, types.HeartbeatRequest{Status: types.WorkerIdle, Consent: worker.Consent, Capabilities: worker.Capabilities, Idle: worker.Idle}, now); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		job := &types.Job{ID: fmt.Sprintf("slot-job-%d", i), Family: types.FamilyCIDev, Name: "slot job", Spec: json.RawMessage(`{}`)}
		if err := srv.Store().CreateJob(job, now); err != nil {
			t.Fatal(err)
		}
	}
	fresh, err := srv.Store().GetWorker(worker.ID)
	if err != nil {
		t.Fatal(err)
	}
	all, err := srv.Store().ListWorkers()
	if err != nil {
		t.Fatal(err)
	}
	cfg := srv.routingConfig(map[string]scheduler.WorkerLoad{})
	if ok, reasons := scheduler.AllowDispatch(fresh, &types.Job{Family: types.FamilyCIDev, CreatedAt: now}, all, cfg, now); !ok {
		t.Fatalf("test worker should match initial job: %v (worker=%+v)", reasons, fresh)
	}
	for poll := 0; poll < 3; poll++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/api/v1/worker/poll", nil)
		srv.handleWorkerPoll(rec, req, worker)
		var response types.PollResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
			t.Fatalf("decode poll response: %v", err)
		}
		if response.Assigned != (poll < 2) {
			t.Fatalf("poll %d assigned=%v, want %v (HTTP %d, body=%s)", poll+1, response.Assigned, poll < 2, rec.Code, rec.Body.String())
		}
	}
	loads, err := srv.Store().ActiveLeaseLoads(time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if got := loads[worker.ID].ActiveSlots; got != 2 {
		t.Fatalf("fresh active slots=%d, want 2", got)
	}
	statusRec := httptest.NewRecorder()
	srv.handleAdminStatus(statusRec, httptest.NewRequest("GET", "/api/v1/status", nil))
	var status types.ClusterStatus
	if err := json.Unmarshal(statusRec.Body.Bytes(), &status); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if status.WorkerSlotsUsed != 2 || status.WorkerSlotsTotal != 2 || status.JobsRunning != 2 || status.JobsQueued != 1 {
		t.Fatalf("status counters do not match claimed leases: %+v", status)
	}
}

func TestCoordinatorSlotTotalsExcludeRevokedWorkers(t *testing.T) {
	srv := startRoutingCoordinator(t, types.PolicyPreferRemote, time.Second, false)
	now := time.Now().UTC()

	workers := []*types.Worker{
		{
			ID: "local-slot-worker", Name: "local", CertSerial: "local-slot-serial", CertPEM: "test",
			Status: types.WorkerIdle, Consent: types.ConsentConfig{OptedIn: true, MaxConcurrentJobs: 1},
			Capabilities: types.CapabilityRecord{IsLocal: true},
		},
		{
			ID: "revoked-slot-worker", Name: "revoked", CertSerial: "revoked-slot-serial", CertPEM: "test",
			Status: types.WorkerIdle, Consent: types.ConsentConfig{OptedIn: true, MaxConcurrentJobs: 1},
		},
	}
	for _, worker := range workers {
		token, err := srv.Store().CreatePairingToken(worker.ID, time.Minute, now)
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.Store().ConsumePairingTokenAndCreateWorker(token.Token, worker, now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srv.Store().RevokeWorker("revoked-slot-worker", "admin", "test", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	statusRec := httptest.NewRecorder()
	srv.handleAdminStatus(statusRec, httptest.NewRequest("GET", "/api/v1/status", nil))
	var status types.ClusterStatus
	if err := json.Unmarshal(statusRec.Body.Bytes(), &status); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if status.WorkerSlotsTotal != 1 {
		t.Fatalf("worker_slots_total=%d, want 1 for the unrevoked local worker only", status.WorkerSlotsTotal)
	}
}
