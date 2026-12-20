package store

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"columbina/internal/types"
)

func TestStorePairingLeaseFencingAndBackup(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "columbina.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	tok, err := st.CreatePairingToken("lab-worker", 5*time.Minute, now)
	if err != nil {
		t.Fatalf("CreatePairingToken: %v", err)
	}

	w1 := &types.Worker{ID: "wrk_1", Name: "w1", Hostname: "h1", OS: "linux", Arch: "amd64", CertSerial: "aaa111", CertPEM: "pem1"}
	if err := st.ConsumePairingTokenAndCreateWorker(tok.Token, w1, now); err != nil {
		t.Fatalf("ConsumePairingToken: %v", err)
	}
	// Token reuse must fail.
	wDup := &types.Worker{ID: "wrk_dup", Name: "dup", Hostname: "h2", OS: "linux", Arch: "amd64", CertSerial: "bbb222", CertPEM: "pem2"}
	if err := st.ConsumePairingTokenAndCreateWorker(tok.Token, wDup, now); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken on reuse, got %v", err)
	}

	tok2, _ := st.CreatePairingToken("lab-worker-2", 5*time.Minute, now)
	w2 := &types.Worker{ID: "wrk_2", Name: "w2", Hostname: "h2", OS: "linux", Arch: "amd64", CertSerial: "ccc333", CertPEM: "pem3"}
	if err := st.ConsumePairingTokenAndCreateWorker(tok2.Token, w2, now); err != nil {
		t.Fatalf("pair w2: %v", err)
	}

	job := &types.Job{
		ID:          "job_1",
		Family:      types.FamilyCIDev,
		Name:        "unit-tests",
		Spec:        json.RawMessage(`{"command":["echo","ok"]}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30},
	}
	if err := st.CreateJob(job, now); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	// Worker 1 claims lease 1.
	l1, _, err := st.ClaimNextLease("wrk_1", func(*types.Job) bool { return true }, now)
	if err != nil || l1 == nil {
		t.Fatalf("ClaimNextLease l1: lease=%v err=%v", l1, err)
	}
	// Lease 1 expires after 31s.
	stale, n, err := st.ExpireStaleLeases(now.Add(31 * time.Second))
	if err != nil || n != 1 || len(stale) != 1 {
		t.Fatalf("ExpireStaleLeases: n=%d stale=%v err=%v", n, stale, err)
	}

	// Worker 2 claims monotonic lease 2 (> lease 1).
	l2, _, err := st.ClaimNextLease("wrk_2", func(*types.Job) bool { return true }, now.Add(32*time.Second))
	if err != nil || l2 == nil || l2.ID <= l1.ID {
		t.Fatalf("expected monotonic lease > %d, got %+v err=%v", l1.ID, l2, err)
	}

	// Stale worker 1 completing lease 1 MUST fail.
	if err := st.CompleteLease(l1.ID, "wrk_1", nil, "", nil, now.Add(33*time.Second)); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease for stale completion, got %v", err)
	}

	// Worker 2 completes lease 2.
	manifest := &types.OutputManifest{
		JobID:   "job_1",
		LeaseID: l2.ID,
		Kind:    "small_http",
		Entries: []types.ArtifactEntry{{Name: "report.txt", Kind: "small_http", RelPath: "report.txt", SizeBytes: 2, SHA256: "deadbeef"}},
	}
	if err := st.CompleteLease(l2.ID, "wrk_2", manifest, "/tmp/promoted", nil, now.Add(34*time.Second)); err != nil {
		t.Fatalf("CompleteLease l2: %v", err)
	}

	// Prune logs older than 14 days while keeping job metadata.
	if err := st.InsertLog("job_1", l2.ID, "stdout", "old log", now.Add(-20*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertLog("job_1", l2.ID, "stdout", "fresh log", now); err != nil {
		t.Fatal(err)
	}
	deleted, err := st.PruneOldLogs(14, now)
	if err != nil || deleted != 1 {
		t.Fatalf("PruneOldLogs deleted=%d err=%v", deleted, err)
	}
	gotJob, err := st.GetJob("job_1")
	if err != nil || gotJob.Status != types.JobCompleted {
		t.Fatalf("job metadata missing or wrong status: %+v err=%v", gotJob, err)
	}

	// Backup and restore.
	backupPath := filepath.Join(dir, "backup.db")
	if err := st.BackupTo(backupPath); err != nil {
		t.Fatalf("BackupTo: %v", err)
	}
	restoredPath := filepath.Join(dir, "restored.db")
	if err := RestoreFrom(backupPath, restoredPath); err != nil {
		t.Fatalf("RestoreFrom: %v", err)
	}
	st2, err := Open(restoredPath)
	if err != nil {
		t.Fatalf("Open restored: %v", err)
	}
	defer st2.Close()
	rj, err := st2.GetJob("job_1")
	if err != nil || rj.Status != types.JobCompleted {
		t.Fatalf("restored job mismatch: %+v err=%v", rj, err)
	}

	// Revocation invalidates certificate immediately.
	if _, err := st2.RevokeWorker("wrk_1", "admin", "test", now); err != nil {
		t.Fatalf("RevokeWorker: %v", err)
	}
	if _, err := st2.GetWorkerByCertSerial("aaa111"); !errors.Is(err, ErrWorkerRevoked) {
		t.Fatalf("expected ErrWorkerRevoked, got %v", err)
	}
}
