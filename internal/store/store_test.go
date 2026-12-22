package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"columbina/internal/types"
	_ "modernc.org/sqlite"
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

func TestRevokeWorkerRejectsCoordinatorLocalWorker(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "columbina.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	tok, err := st.CreatePairingToken("local", time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	local := &types.Worker{
		ID: "wrk_local", Name: "local", CertSerial: "local-serial", CertPEM: "local-cert",
		Capabilities: types.CapabilityRecord{IsLocal: true},
	}
	if err := st.ConsumePairingTokenAndCreateWorker(tok.Token, local, now); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RevokeWorker(local.ID, "admin", "test", now.Add(time.Second)); !errors.Is(err, ErrLocalWorkerProtected) {
		t.Fatalf("RevokeWorker(local) error=%v, want ErrLocalWorkerProtected", err)
	}
	got, err := st.GetWorker(local.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status == types.WorkerRevoked || got.RevokedAt != nil {
		t.Fatalf("local worker was mutated by rejected revoke: status=%q revoked_at=%v", got.Status, got.RevokedAt)
	}

	remoteToken, err := st.CreatePairingToken("remote", time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	remote := &types.Worker{ID: "wrk_remote", Name: "remote", CertSerial: "remote-serial", CertPEM: "remote-cert"}
	if err := st.ConsumePairingTokenAndCreateWorker(remoteToken.Token, remote, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RevokeWorker(remote.ID, "admin", "test", now.Add(time.Second)); err != nil {
		t.Fatalf("RevokeWorker(remote) failed: %v", err)
	}
}

func TestStoreTwoPhasePromotionAndAbort(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "columbina.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	tok, _ := st.CreatePairingToken("w", 5*time.Minute, now)
	_ = st.ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_p", Name: "p", OS: "linux", Arch: "amd64", CertSerial: "ser1", CertPEM: "pem"}, now)

	job := &types.Job{
		ID:          "job_p",
		Family:      types.FamilyCIDev,
		Name:        "two-phase",
		Spec:        json.RawMessage(`{"command":["echo","ok"]}`),
		RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 2, LeaseDurationSec: 30},
	}
	if err := st.CreateJob(job, now); err != nil {
		t.Fatal(err)
	}
	lease, _, err := st.ClaimNextLease("wrk_p", func(*types.Job) bool { return true }, now)
	if err != nil || lease == nil {
		t.Fatalf("ClaimNextLease: %v", err)
	}

	manifest := &types.OutputManifest{
		JobID:   "job_p",
		LeaseID: lease.ID,
		Kind:    "small_http",
		Entries: []types.ArtifactEntry{{Name: "out.txt", Kind: "small_http", RelPath: "out.txt", SizeBytes: 4, SHA256: "abcd"}},
	}
	if _, err := st.BeginPromotion(lease.ID, "wrk_p", manifest, "/tmp/dest", nil, now.Add(time.Second)); err != nil {
		t.Fatalf("BeginPromotion: %v", err)
	}
	// Idempotent BeginPromotion retry succeeds while in LeasePromoting.
	if _, err := st.BeginPromotion(lease.ID, "wrk_p", manifest, "/tmp/dest", nil, now.Add(2*time.Second)); err != nil {
		t.Fatalf("BeginPromotion idempotent retry: %v", err)
	}
	// CancelJob must reject jobs already in JobPromoting.
	if err := st.CancelJob("job_p", "admin", now.Add(2*time.Second)); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("expected ErrInvalidOperation canceling promoting job, got %v", err)
	}
	// ExpireStaleLeases must not overwrite promoting lease.
	if _, n, err := st.ExpireStaleLeases(now.Add(60 * time.Second)); err != nil || n != 0 {
		t.Fatalf("expected 0 expired promoting leases, got n=%d err=%v", n, err)
	}
	pending, err := st.ListPendingPromotions()
	if err != nil || len(pending) != 1 || pending[0].JobID != "job_p" {
		t.Fatalf("expected 1 pending promotion, got %+v err=%v", pending, err)
	}
	// AbortPromotion requeues retry-safe job.
	if err := st.AbortPromotion(lease.ID, "coordinator", "disk full", true, now.Add(3*time.Second)); err != nil {
		t.Fatalf("AbortPromotion: %v", err)
	}
	j, _ := st.GetJob("job_p")
	if j.Status != types.JobQueued {
		t.Fatalf("expected job requeued after abort, got %s", j.Status)
	}

	// Claim again, begin promotion, and finalize.
	lease2, _, err := st.ClaimNextLease("wrk_p", func(*types.Job) bool { return true }, now.Add(4*time.Second))
	if err != nil || lease2 == nil {
		t.Fatalf("ClaimNextLease 2: %v", err)
	}
	manifest.LeaseID = lease2.ID
	if _, err := st.BeginPromotion(lease2.ID, "wrk_p", manifest, "/tmp/dest", nil, now.Add(5*time.Second)); err != nil {
		t.Fatalf("BeginPromotion 2: %v", err)
	}
	if err := st.FinalizePromotion(lease2.ID, "wrk_p", manifest, "/tmp/dest", now.Add(6*time.Second)); err != nil {
		t.Fatalf("FinalizePromotion: %v", err)
	}
	// Duplicate FinalizePromotion is idempotent; BeginPromotion returns ErrAlreadyCompleted.
	if err := st.FinalizePromotion(lease2.ID, "wrk_p", manifest, "/tmp/dest", now.Add(7*time.Second)); err != nil {
		t.Fatalf("FinalizePromotion duplicate: %v", err)
	}
	if _, err := st.BeginPromotion(lease2.ID, "wrk_p", manifest, "/tmp/dest", nil, now.Add(7*time.Second)); !errors.Is(err, ErrAlreadyCompleted) {
		t.Fatalf("expected ErrAlreadyCompleted, got %v", err)
	}
}

func TestBeginPromotionZeroTimeChecksExpiryInsideTx(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UTC()
	tok, err := st.CreatePairingToken("tx-exp", 5*time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	w := &types.Worker{ID: "wrk_txexp", Name: "txexp", OS: "linux", Arch: "amd64", CertSerial: "txexp1", CertPEM: "pem"}
	if err := st.ConsumePairingTokenAndCreateWorker(tok.Token, w, now); err != nil {
		t.Fatal(err)
	}

	// Lease 1: unexpired with 2s TTL -> BeginPromotion with zero time succeeds.
	j1 := &types.Job{ID: "job_txexp_ok", Family: types.FamilyCIDev, Name: "ok", Spec: json.RawMessage(`{}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, LeaseDurationSec: 2}}
	if err := st.CreateJob(j1, now); err != nil {
		t.Fatal(err)
	}
	l1, _, err := st.ClaimNextLease("wrk_txexp", func(j *types.Job) bool { return j.ID == j1.ID }, now)
	if err != nil || l1 == nil {
		t.Fatalf("ClaimNextLease 1: %v", err)
	}
	m1 := &types.OutputManifest{JobID: j1.ID, LeaseID: l1.ID, Kind: "small_http"}
	if _, err := st.BeginPromotion(l1.ID, "wrk_txexp", m1, "/tmp/d1", nil, time.Time{}); err != nil {
		t.Fatalf("expected unexpired zero-time BeginPromotion success, got %v", err)
	}

	// Lease 2: 1s TTL, sleep past expiry -> BeginPromotion with zero time returns ErrStaleLease.
	j2 := &types.Job{ID: "job_txexp_late", Family: types.FamilyCIDev, Name: "late", Spec: json.RawMessage(`{}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, LeaseDurationSec: 1}}
	if err := st.CreateJob(j2, now); err != nil {
		t.Fatal(err)
	}
	l2, _, err := st.ClaimNextLease("wrk_txexp", func(j *types.Job) bool { return j.ID == j2.ID }, now)
	if err != nil || l2 == nil {
		t.Fatalf("ClaimNextLease 2: %v", err)
	}
	time.Sleep(1100 * time.Millisecond)
	m2 := &types.OutputManifest{JobID: j2.ID, LeaseID: l2.ID, Kind: "small_http"}
	if _, err := st.BeginPromotion(l2.ID, "wrk_txexp", m2, "/tmp/d2", nil, time.Time{}); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease after expiry with zero time, got %v", err)
	}
}

func TestListCompletedJobsWithPromotedPathUnbounded(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	tx, err := st.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO jobs (
		id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
		attempt_count, max_retries, promoted_path, created_at, updated_at, completed_at
	) VALUES (?, 'ci_dev', 'ci_dev', ?, 'completed', '{}', '{}', '{}', 1, 0, ?, ?, ?, ?)`)
	if err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	base := time.Now().UTC().Add(-2000 * time.Second)
	for i := 0; i < 1005; i++ {
		ts := fmtTime(base.Add(time.Duration(i) * time.Second))
		if _, err := stmt.Exec(
			"job_bulk_"+string(rune('a'+(i%26)))+fmtTime(base.Add(time.Duration(i)*time.Millisecond))+strconv.Itoa(i),
			"bulk",
			"/tmp/out",
			ts, ts, ts,
		); err != nil {
			stmt.Close()
			tx.Rollback()
			t.Fatal(err)
		}
	}
	stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	got, err := st.ListCompletedJobsWithPromotedPath()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1005 {
		t.Fatalf("expected all 1005 completed jobs returned without 1000-row cap, got %d", len(got))
	}
}

func TestJobsCleanupPendingLifecycleAndMigration(t *testing.T) {
	t.Run("lifecycle_with_many_clean_jobs", func(t *testing.T) {
		st, err := Open(filepath.Join(t.TempDir(), "test.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		// Seed 1,005 clean completed jobs (cleanup_pending = 0).
		tx, err := st.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := tx.Prepare(`INSERT INTO jobs (
			id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
			attempt_count, max_retries, promoted_path, cleanup_pending, created_at, updated_at, completed_at
		) VALUES (?, 'ci_dev', 'ci_dev', 'clean', 'completed', '{}', '{}', '{}', 1, 0, '/tmp/clean', 0, ?, ?, ?)`)
		if err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		base := time.Now().UTC().Add(-2000 * time.Second)
		for i := 0; i < 1005; i++ {
			ts := fmtTime(base.Add(time.Duration(i) * time.Second))
			if _, err := stmt.Exec("job_clean_"+strconv.Itoa(i), ts, ts, ts); err != nil {
				stmt.Close()
				tx.Rollback()
				t.Fatal(err)
			}
		}
		stmt.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}

		now := time.Now().UTC()
		tok, err := st.CreatePairingToken("cp", 5*time.Minute, now)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: "wrk_cp", Name: "cp", OS: "linux", Arch: "amd64", CertSerial: "cp1", CertPEM: "pem"}, now); err != nil {
			t.Fatal(err)
		}
		job := &types.Job{ID: "job_dirty_1", Family: types.FamilyCIDev, Name: "dirty", Spec: json.RawMessage(`{"command":["echo","ok"]}`), RetryPolicy: types.RetryPolicy{RetrySafe: true, MaxRetries: 1, LeaseDurationSec: 30}}
		if err := st.CreateJob(job, now); err != nil {
			t.Fatal(err)
		}
		l, _, err := st.ClaimNextLease("wrk_cp", func(j *types.Job) bool { return j.ID == job.ID }, now)
		if err != nil {
			t.Fatal(err)
		}
		m := &types.OutputManifest{JobID: job.ID, LeaseID: l.ID, Kind: "small_http"}
		if _, err := st.BeginPromotion(l.ID, "wrk_cp", m, "/tmp/dirty", nil, now); err != nil {
			t.Fatal(err)
		}
		if err := st.FinalizePromotion(l.ID, "wrk_cp", m, "/tmp/dirty", now); err != nil {
			t.Fatal(err)
		}

		pending, err := st.ListJobsPendingCleanup()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) != 1 || pending[0].ID != job.ID {
			t.Fatalf("expected only %s pending cleanup, got %+v", job.ID, pending)
		}

		if err := st.MarkJobCleanupDone(job.ID); err != nil {
			t.Fatal(err)
		}
		pending, err = st.ListJobsPendingCleanup()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) != 0 {
			t.Fatalf("expected 0 jobs pending cleanup after mark done, got %d", len(pending))
		}
	})

	t.Run("migrates_pre_cleanup_pending_schema", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "legacy.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, err = rawDB.Exec(`CREATE TABLE jobs (
			id TEXT PRIMARY KEY,
			family TEXT NOT NULL,
			adapter TEXT NOT NULL,
			name TEXT NOT NULL,
			status TEXT NOT NULL,
			spec_json TEXT NOT NULL,
			requirements_json TEXT NOT NULL,
			retry_policy_json TEXT NOT NULL,
			attempt_count INTEGER NOT NULL DEFAULT 0,
			max_retries INTEGER NOT NULL DEFAULT 2,
			active_lease_id INTEGER,
			checkpoint_json TEXT,
			output_manifest_json TEXT,
			promoted_path TEXT,
			error_message TEXT,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			completed_at TEXT
		)`)
		if err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		ts := fmtTime(time.Now().UTC())
		_, err = rawDB.Exec(`INSERT INTO jobs (
			id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
			attempt_count, max_retries, promoted_path, created_at, updated_at, completed_at
		) VALUES
		('job_mig_pending', 'ci_dev', 'ci_dev', 'old', 'completed', '{}', '{}', '{}', 1, 0, '/tmp/old', ?, ?, ?),
		('job_mig_noprom', 'ci_dev', 'ci_dev', 'noprom', 'completed', '{}', '{}', '{}', 1, 0, '', ?, ?, ?)`,
			ts, ts, ts, ts, ts, ts)
		if err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		rawDB.Close()

		st, err := Open(dbPath)
		if err != nil {
			t.Fatalf("Open migrated db: %v", err)
		}
		defer st.Close()

		pending, err := st.ListJobsPendingCleanup()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) != 1 || pending[0].ID != "job_mig_pending" {
			t.Fatalf("expected only job_mig_pending backfilled, got %+v", pending)
		}
		if err := st.MarkJobCleanupDone("job_mig_pending"); err != nil {
			t.Fatal(err)
		}
		pending, err = st.ListJobsPendingCleanup()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) != 0 {
			t.Fatalf("expected 0 pending after mark done, got %d", len(pending))
		}
	})

	t.Run("rollback_on_interrupted_migration_preserves_backfill", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "interrupted_mig.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		rawDB.SetMaxOpenConns(1)
		_, err = rawDB.Exec(`CREATE TABLE jobs (
			id TEXT PRIMARY KEY,
			family TEXT NOT NULL,
			adapter TEXT NOT NULL,
			name TEXT NOT NULL,
			status TEXT NOT NULL,
			spec_json TEXT NOT NULL,
			requirements_json TEXT NOT NULL,
			retry_policy_json TEXT NOT NULL,
			attempt_count INTEGER NOT NULL DEFAULT 0,
			max_retries INTEGER NOT NULL DEFAULT 2,
			active_lease_id INTEGER,
			checkpoint_json TEXT,
			output_manifest_json TEXT,
			promoted_path TEXT,
			error_message TEXT,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			completed_at TEXT
		)`)
		if err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		ts := fmtTime(time.Now().UTC())
		if _, err := rawDB.Exec(`INSERT INTO jobs (
			id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
			attempt_count, max_retries, promoted_path, created_at, updated_at, completed_at
		) VALUES ('job_int_mig', 'ci_dev', 'ci_dev', 'old', 'completed', '{}', '{}', '{}', 1, 0, '/tmp/old', ?, ?, ?)`,
			ts, ts, ts); err != nil {
			rawDB.Close()
			t.Fatal(err)
		}

		// Simulate crash/interruption between ALTER TABLE and backfill UPDATE.
		partial := &Store{
			db:     rawDB,
			dbPath: dbPath,
			beforeCleanupMigrationBackfillHook: func() error {
				return errors.New("simulated crash before backfill")
			},
		}
		if err := partial.migrateCleanupPending(); err == nil {
			rawDB.Close()
			t.Fatal("expected simulated migration failure")
		}
		tx, err := rawDB.Begin()
		if err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		hasCol, err := tableHasColumnTx(tx, "jobs", "cleanup_pending")
		_ = tx.Rollback()
		rawDB.Close()
		if err != nil {
			t.Fatal(err)
		}
		if hasCol {
			t.Fatal("expected ALTER TABLE cleanup_pending to roll back on interrupted migration")
		}

		// Next startup must perform both column addition and backfill cleanly.
		st, err := Open(dbPath)
		if err != nil {
			t.Fatalf("Open after rolled-back migration: %v", err)
		}
		defer st.Close()
		pending, err := st.ListJobsPendingCleanup()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) != 1 || pending[0].ID != "job_int_mig" {
			t.Fatalf("expected job_int_mig backfilled on retry startup, got %+v", pending)
		}
	})

	t.Run("repairs_already_interrupted_v099_migration", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "v099_partial.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, err = rawDB.Exec(`CREATE TABLE jobs (
			id TEXT PRIMARY KEY,
			family TEXT NOT NULL,
			adapter TEXT NOT NULL,
			name TEXT NOT NULL,
			status TEXT NOT NULL,
			spec_json TEXT NOT NULL,
			requirements_json TEXT NOT NULL,
			retry_policy_json TEXT NOT NULL,
			attempt_count INTEGER NOT NULL DEFAULT 0,
			max_retries INTEGER NOT NULL DEFAULT 2,
			active_lease_id INTEGER,
			checkpoint_json TEXT,
			output_manifest_json TEXT,
			promoted_path TEXT,
			cleanup_pending INTEGER NOT NULL DEFAULT 0,
			error_message TEXT,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			completed_at TEXT
		)`)
		if err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		ts := fmtTime(time.Now().UTC())
		if _, err := rawDB.Exec(`INSERT INTO jobs (
			id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
			attempt_count, max_retries, promoted_path, cleanup_pending, created_at, updated_at, completed_at
		) VALUES ('job_v099_stuck', 'ci_dev', 'ci_dev', 'old', 'completed', '{}', '{}', '{}', 1, 0, '/tmp/old', 0, ?, ?, ?)`,
			ts, ts, ts); err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		rawDB.Close()

		// First open sees cleanup_pending column present, but missing schema_migrations marker -> runs backfill once.
		st, err := Open(dbPath)
		if err != nil {
			t.Fatalf("Open v0.9.9 partial db: %v", err)
		}
		pending, err := st.ListJobsPendingCleanup()
		if err != nil {
			st.Close()
			t.Fatal(err)
		}
		if len(pending) != 1 || pending[0].ID != "job_v099_stuck" {
			st.Close()
			t.Fatalf("expected job_v099_stuck backfilled on repair, got %+v", pending)
		}
		if err := st.MarkJobCleanupDone("job_v099_stuck"); err != nil {
			st.Close()
			t.Fatal(err)
		}
		st.Close()

		// Second open sees schema_migrations marker -> must NOT re-backfill.
		st2, err := Open(dbPath)
		if err != nil {
			t.Fatalf("reopen repaired db: %v", err)
		}
		defer st2.Close()
		pending2, err := st2.ListJobsPendingCleanup()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending2) != 0 {
			t.Fatalf("expected 0 pending jobs after reopen, got %+v", pending2)
		}
	})
}
