package store

import (
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"columbina/internal/storage"
	"columbina/internal/types"
)

var (
	ErrNotFound             = errors.New("not found")
	ErrInvalidToken         = errors.New("pairing token invalid, expired, or already used")
	ErrWorkerRevoked        = errors.New("worker certificate has been revoked")
	ErrLocalWorkerProtected = errors.New("coordinator-local worker cannot be revoked")
	ErrStaleLease           = errors.New("lease is expired, inactive, or superseded by a newer fencing token")
	ErrAlreadyCompleted     = errors.New("lease already completed")
	ErrInvalidOperation     = errors.New("invalid state transition")
)

// PendingPromotion describes a job whose lease entered two-phase promotion before finalizing.
type PendingPromotion struct {
	JobID          string
	LeaseID        int64
	WorkerID       string
	StagingRelPath string
	PromotedPath   string
	Manifest       *types.OutputManifest
}

// Store wraps a strictly local SQLite database for durable Columbina coordinator state.
type Store struct {
	db                                 *sql.DB
	dbPath                             string
	beforeCleanupMigrationBackfillHook func() error
}

// Open opens or initializes the local SQLite database with WAL, foreign keys, and FULL synchronous durability.
func Open(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)", filepath.ToSlash(dbPath))
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// Single serialized connection avoids SQLITE_BUSY under concurrent coordinator goroutines.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	pragmas := []string{
		"PRAGMA busy_timeout=5000;",
		"PRAGMA journal_mode=WAL;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA synchronous=FULL;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("exec %s: %w", p, err)
		}
	}

	s := &Store{db: db, dbPath: dbPath}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Path returns the filesystem path of the SQLite database.
func (s *Store) Path() string {
	return s.dbPath
}

// Close closes the underlying SQLite database handle.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) migrate() error {
	schema := `
CREATE TABLE IF NOT EXISTS workers (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	hostname TEXT NOT NULL,
	os TEXT NOT NULL,
	arch TEXT NOT NULL,
	status TEXT NOT NULL,
	cert_serial TEXT NOT NULL UNIQUE,
	cert_pem TEXT NOT NULL,
	revoked_at TEXT,
	last_seen_at TEXT,
	capabilities_json TEXT NOT NULL,
	consent_json TEXT NOT NULL,
	idle_json TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pairing_tokens (
	token_hash TEXT PRIMARY KEY,
	label TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	used_at TEXT,
	used_by_worker_id TEXT,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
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
);

CREATE TABLE IF NOT EXISTS leases (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	job_id TEXT NOT NULL,
	worker_id TEXT NOT NULL,
	state TEXT NOT NULL,
	staging_rel_path TEXT NOT NULL,
	granted_at TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	last_heartbeat_at TEXT NOT NULL,
	ended_at TEXT,
	checkpoint_json TEXT,
	FOREIGN KEY(job_id) REFERENCES jobs(id),
	FOREIGN KEY(worker_id) REFERENCES workers(id)
);

CREATE INDEX IF NOT EXISTS idx_leases_state_expires ON leases(state, expires_at);
CREATE INDEX IF NOT EXISTS idx_jobs_status_created ON jobs(status, created_at);

CREATE TABLE IF NOT EXISTS artifacts (
	id TEXT PRIMARY KEY,
	job_id TEXT NOT NULL,
	lease_id INTEGER NOT NULL,
	name TEXT NOT NULL,
	kind TEXT NOT NULL,
	storage_path TEXT NOT NULL,
	logical_path TEXT,
	sha256 TEXT NOT NULL,
	size_bytes INTEGER NOT NULL,
	promoted INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	FOREIGN KEY(job_id) REFERENCES jobs(id)
);

CREATE TABLE IF NOT EXISTS job_logs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	job_id TEXT NOT NULL,
	lease_id INTEGER,
	stream TEXT NOT NULL,
	content TEXT NOT NULL,
	created_at TEXT NOT NULL,
	FOREIGN KEY(job_id) REFERENCES jobs(id)
);

CREATE INDEX IF NOT EXISTS idx_job_logs_created ON job_logs(created_at);
CREATE INDEX IF NOT EXISTS idx_job_logs_job ON job_logs(job_id, id);

CREATE TABLE IF NOT EXISTS services (
	name TEXT NOT NULL,
	worker_id TEXT NOT NULL,
	enabled_by_owner INTEGER NOT NULL DEFAULT 0,
	endpoint_url TEXT NOT NULL,
	health_status TEXT NOT NULL,
	last_health_check_at TEXT,
	drain_window_sec INTEGER NOT NULL DEFAULT 15,
	metadata_json TEXT,
	PRIMARY KEY(name, worker_id),
	FOREIGN KEY(worker_id) REFERENCES workers(id)
);

CREATE TABLE IF NOT EXISTS audit_logs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	timestamp TEXT NOT NULL,
	actor TEXT NOT NULL,
	action TEXT NOT NULL,
	target_type TEXT NOT NULL,
	target_id TEXT NOT NULL,
	details_json TEXT
);
`
	if _, err := s.db.Exec(schema); err != nil {
		return err
	}
	return s.migrateCleanupPending()
}

const cleanupPendingBackfillMigration = "jobs_cleanup_pending_backfill_v1"

func (s *Store) migrateCleanupPending() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS schema_migrations (
		name TEXT PRIMARY KEY,
		applied_at TEXT NOT NULL
	)`); err != nil {
		return err
	}

	var applied int
	if err := tx.QueryRow(`SELECT COUNT(1) FROM schema_migrations WHERE name = ?`, cleanupPendingBackfillMigration).Scan(&applied); err != nil {
		return err
	}

	hasCleanupCol, err := tableHasColumnTx(tx, "jobs", "cleanup_pending")
	if err != nil {
		return err
	}
	if !hasCleanupCol {
		if _, err := tx.Exec(`ALTER TABLE jobs ADD COLUMN cleanup_pending INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	if applied == 0 {
		if s.beforeCleanupMigrationBackfillHook != nil {
			if err := s.beforeCleanupMigrationBackfillHook(); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(`UPDATE jobs SET cleanup_pending = 1 WHERE status = ? AND promoted_path != ''`, string(types.JobCompleted)); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO schema_migrations (name, applied_at) VALUES (?, ?)`,
			cleanupPendingBackfillMigration, fmtTime(time.Now().UTC())); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`CREATE INDEX IF NOT EXISTS idx_jobs_cleanup_pending ON jobs(status, cleanup_pending)`); err != nil {
		return err
	}
	return tx.Commit()
}

func tableHasColumnTx(tx *sql.Tx, table, column string) (bool, error) {
	rows, err := tx.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, ctype string
		var notNull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

func randomID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(token)))
	return hex.EncodeToString(sum[:])
}

func fmtTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func parseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t, _ = time.Parse(time.RFC3339, s)
	}
	return t.UTC()
}

// CreatePairingToken generates and stores a short-lived one-time pairing token (hashed at rest).
func (s *Store) CreatePairingToken(label string, ttl time.Duration, now time.Time) (*types.PairingTokenInfo, error) {
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, err
	}
	token := strings.ToUpper(hex.EncodeToString(raw[:]))
	// Format into readable groups.
	formatted := fmt.Sprintf("%s-%s-%s-%s", token[0:4], token[4:8], token[8:12], token[12:16])
	expires := now.UTC().Add(ttl)

	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	_, err = tx.Exec(`INSERT INTO pairing_tokens (token_hash, label, expires_at, created_at) VALUES (?, ?, ?, ?)`,
		hashToken(formatted), label, fmtTime(expires), fmtTime(now))
	if err != nil {
		return nil, err
	}
	if err := appendAuditTx(tx, now, "admin", "pairing_token.created", "pairing_token", label, map[string]any{"expires_at": fmtTime(expires)}); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &types.PairingTokenInfo{
		Token:     formatted,
		Label:     label,
		ExpiresAt: expires,
	}, nil
}

// ValidatePairingToken checks whether a token exists, is unused, and has not expired.
func (s *Store) ValidatePairingToken(token string, now time.Time) error {
	var expiresAt string
	var usedAt sql.NullString
	err := s.db.QueryRow(`SELECT expires_at, used_at FROM pairing_tokens WHERE token_hash = ?`, hashToken(token)).
		Scan(&expiresAt, &usedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalidToken
	}
	if err != nil {
		return err
	}
	if usedAt.Valid && usedAt.String != "" {
		return ErrInvalidToken
	}
	if !parseTime(expiresAt).After(now.UTC()) {
		return ErrInvalidToken
	}
	return nil
}

// ConsumePairingTokenAndCreateWorker atomically consumes a valid one-time token and inserts the paired worker.
func (s *Store) ConsumePairingTokenAndCreateWorker(token string, worker *types.Worker, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var expiresAt string
	var usedAt sql.NullString
	th := hashToken(token)
	err = tx.QueryRow(`SELECT expires_at, used_at FROM pairing_tokens WHERE token_hash = ?`, th).
		Scan(&expiresAt, &usedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalidToken
	}
	if err != nil {
		return err
	}
	if (usedAt.Valid && usedAt.String != "") || !parseTime(expiresAt).After(now.UTC()) {
		return ErrInvalidToken
	}

	if worker.ID == "" {
		worker.ID = randomID("wrk")
	}
	worker.CreatedAt = now.UTC()
	if worker.Status == "" {
		worker.Status = types.WorkerPaired
	}
	if worker.Consent.GPUPolicy == "" {
		worker.Consent = types.DefaultConsentConfig()
	}

	capsJSON, _ := json.Marshal(worker.Capabilities)
	consentJSON, _ := json.Marshal(worker.Consent)
	idleJSON, _ := json.Marshal(worker.Idle)

	_, err = tx.Exec(`INSERT INTO workers
		(id, name, hostname, os, arch, status, cert_serial, cert_pem, last_seen_at, capabilities_json, consent_json, idle_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		worker.ID, worker.Name, worker.Hostname, worker.OS, worker.Arch, string(worker.Status),
		worker.CertSerial, worker.CertPEM, fmtTime(now), string(capsJSON), string(consentJSON), string(idleJSON), fmtTime(now))
	if err != nil {
		return fmt.Errorf("insert worker: %w", err)
	}
	res, err := tx.Exec(`UPDATE pairing_tokens SET used_at = ?, used_by_worker_id = ? WHERE token_hash = ? AND used_at IS NULL`,
		fmtTime(now), worker.ID, th)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrInvalidToken
	}
	if err := appendAuditTx(tx, now, worker.ID, "worker.paired", "worker", worker.ID, map[string]any{
		"name":        worker.Name,
		"os":          worker.OS,
		"arch":        worker.Arch,
		"cert_serial": worker.CertSerial,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// GetWorkerByCertSerial returns the worker matching certSerial if not revoked.
func (s *Store) GetWorkerByCertSerial(certSerial string) (*types.Worker, error) {
	row := s.db.QueryRow(`SELECT id, name, hostname, os, arch, status, cert_serial, cert_pem, revoked_at, last_seen_at, capabilities_json, consent_json, idle_json, created_at
		FROM workers WHERE cert_serial = ?`, certSerial)
	w, err := scanWorker(row)
	if err != nil {
		return nil, err
	}
	if w.RevokedAt != nil || w.Status == types.WorkerRevoked {
		return w, ErrWorkerRevoked
	}
	return w, nil
}

// GetWorker fetches a worker by ID.
func (s *Store) GetWorker(workerID string) (*types.Worker, error) {
	row := s.db.QueryRow(`SELECT id, name, hostname, os, arch, status, cert_serial, cert_pem, revoked_at, last_seen_at, capabilities_json, consent_json, idle_json, created_at
		FROM workers WHERE id = ?`, workerID)
	return scanWorker(row)
}

// ListWorkers returns all workers ordered by creation time.
func (s *Store) ListWorkers() ([]types.Worker, error) {
	rows, err := s.db.Query(`SELECT id, name, hostname, os, arch, status, cert_serial, cert_pem, revoked_at, last_seen_at, capabilities_json, consent_json, idle_json, created_at
		FROM workers ORDER BY created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.Worker, 0)
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *w)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	_ = rows.Close()
	loads, err := s.ActiveLeaseLoads(time.Now().UTC())
	if err != nil {
		return nil, err
	}
	for i := range out {
		out[i].MaxConcurrentJobs = out[i].Consent.EffectiveMaxConcurrentJobs()
		load := loads[out[i].ID]
		out[i].ActiveSlots = load.ActiveSlots
		out[i].GPUActiveSlots = load.GPUActive
	}
	return out, nil
}

type scanner interface {
	Scan(dest ...any) error
}

func scanWorker(sc scanner) (*types.Worker, error) {
	var w types.Worker
	var status, capsJSON, consentJSON, idleJSON, createdAt string
	var revokedAt, lastSeenAt sql.NullString
	err := sc.Scan(&w.ID, &w.Name, &w.Hostname, &w.OS, &w.Arch, &status, &w.CertSerial, &w.CertPEM,
		&revokedAt, &lastSeenAt, &capsJSON, &consentJSON, &idleJSON, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	w.Status = types.WorkerStatus(status)
	w.CreatedAt = parseTime(createdAt)
	if revokedAt.Valid && revokedAt.String != "" {
		t := parseTime(revokedAt.String)
		w.RevokedAt = &t
	}
	if lastSeenAt.Valid && lastSeenAt.String != "" {
		t := parseTime(lastSeenAt.String)
		w.LastSeenAt = &t
	}
	_ = json.Unmarshal([]byte(capsJSON), &w.Capabilities)
	_ = json.Unmarshal([]byte(consentJSON), &w.Consent)
	_ = json.Unmarshal([]byte(idleJSON), &w.Idle)
	return &w, nil
}

// UpdateWorkerHeartbeat persists live capabilities, consent settings, idle snapshot, and optional services.
func (s *Store) UpdateWorkerHeartbeat(workerID string, req types.HeartbeatRequest, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var revokedAt sql.NullString
	var status string
	if err := tx.QueryRow(`SELECT revoked_at, status FROM workers WHERE id = ?`, workerID).Scan(&revokedAt, &status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if (revokedAt.Valid && revokedAt.String != "") || types.WorkerStatus(status) == types.WorkerRevoked {
		return ErrWorkerRevoked
	}

	effectiveStatus := req.Status
	if effectiveStatus == "" {
		switch {
		case req.Consent.Paused:
			effectiveStatus = types.WorkerPaused
		case req.Idle.IsIdle && req.Consent.OptedIn && !req.Idle.InQuietHours:
			effectiveStatus = types.WorkerIdle
		default:
			effectiveStatus = types.WorkerPaired
		}
	}
	capsJSON, _ := json.Marshal(req.Capabilities)
	consentJSON, _ := json.Marshal(req.Consent)
	idleJSON, _ := json.Marshal(req.Idle)
	_, err = tx.Exec(`UPDATE workers SET status = ?, hostname = ?, os = ?, arch = ?, last_seen_at = ?, capabilities_json = ?, consent_json = ?, idle_json = ? WHERE id = ?`,
		string(effectiveStatus), req.Capabilities.Hostname, req.Capabilities.OS, req.Capabilities.Arch,
		fmtTime(now), string(capsJSON), string(consentJSON), string(idleJSON), workerID)
	if err != nil {
		return err
	}

	if err := upsertServicesTx(tx, workerID, req.Services, now); err != nil {
		return err
	}
	return tx.Commit()
}

// RevokeWorker immediately invalidates a worker's certificate, active leases, and live services.
func (s *Store) RevokeWorker(workerID, actor, reason string, now time.Time) (staleStaging []string, err error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var capabilitiesJSON string
	if err := tx.QueryRow(`SELECT capabilities_json FROM workers WHERE id = ?`, workerID).Scan(&capabilitiesJSON); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	var capabilities types.CapabilityRecord
	if err := json.Unmarshal([]byte(capabilitiesJSON), &capabilities); err != nil {
		return nil, fmt.Errorf("decode worker capabilities before revoke: %w", err)
	}
	if capabilities.IsLocal {
		return nil, ErrLocalWorkerProtected
	}

	res, err := tx.Exec(`UPDATE workers SET status = ?, revoked_at = ? WHERE id = ? AND revoked_at IS NULL`,
		string(types.WorkerRevoked), fmtTime(now), workerID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		var exists int
		if qErr := tx.QueryRow(`SELECT COUNT(1) FROM workers WHERE id = ?`, workerID).Scan(&exists); qErr != nil {
			return nil, qErr
		}
		if exists == 0 {
			return nil, ErrNotFound
		}
		return nil, nil // already revoked
	}

	// Revoke all active leases held by this worker and re-queue retry-safe jobs.
	rows, err := tx.Query(`SELECT id, job_id, staging_rel_path FROM leases WHERE worker_id = ? AND state = ?`,
		workerID, string(types.LeaseActive))
	if err != nil {
		return nil, err
	}
	type activeLease struct {
		id      int64
		jobID   string
		staging string
	}
	var leases []activeLease
	for rows.Next() {
		var al activeLease
		if err := rows.Scan(&al.id, &al.jobID, &al.staging); err != nil {
			rows.Close()
			return nil, err
		}
		leases = append(leases, al)
	}
	rows.Close()

	for _, al := range leases {
		if _, err := tx.Exec(`UPDATE leases SET state = ?, ended_at = ? WHERE id = ?`,
			string(types.LeaseRevoked), fmtTime(now), al.id); err != nil {
			return nil, err
		}
		if err := requeueOrFailJobTx(tx, al.jobID, "worker revoked", now); err != nil {
			return nil, err
		}
		if al.staging != "" {
			staleStaging = append(staleStaging, al.staging)
		}
	}

	_, _ = tx.Exec(`UPDATE services SET health_status = 'unhealthy', enabled_by_owner = 0 WHERE worker_id = ?`, workerID)

	if err := appendAuditTx(tx, now, actor, "worker.revoked", "worker", workerID, map[string]any{
		"reason":         reason,
		"revoked_leases": len(leases),
	}); err != nil {
		return nil, err
	}
	return staleStaging, tx.Commit()
}

// CreateJob durably persists a new queued job.
func (s *Store) CreateJob(job *types.Job, now time.Time) error {
	if job.ID == "" {
		job.ID = randomID("job")
	}
	if !types.ValidFamily(job.Family) {
		return fmt.Errorf("invalid workload family: %s", job.Family)
	}
	if job.Adapter == "" {
		job.Adapter = string(job.Family)
	}
	if job.Status == "" {
		job.Status = types.JobQueued
	}
	if len(job.Spec) == 0 {
		job.Spec = json.RawMessage(`{}`)
	}
	if job.RetryPolicy.LeaseDurationSec <= 0 {
		job.RetryPolicy.LeaseDurationSec = 60
	}
	if job.RetryPolicy.MaxRetries < 0 {
		job.RetryPolicy.MaxRetries = 0
	}
	job.MaxRetries = job.RetryPolicy.MaxRetries
	job.CreatedAt = now.UTC()
	job.UpdatedAt = now.UTC()

	reqJSON, _ := json.Marshal(job.Requirements)
	rpJSON, _ := json.Marshal(job.RetryPolicy)

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	_, err = tx.Exec(`INSERT INTO jobs
		(id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json, attempt_count, max_retries, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)`,
		job.ID, string(job.Family), job.Adapter, job.Name, string(job.Status),
		string(job.Spec), string(reqJSON), string(rpJSON), job.MaxRetries, fmtTime(now), fmtTime(now))
	if err != nil {
		return err
	}
	if err := appendAuditTx(tx, now, "admin", "job.created", "job", job.ID, map[string]any{
		"name":    job.Name,
		"family":  job.Family,
		"adapter": job.Adapter,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// GetJob retrieves a job by ID.
func (s *Store) GetJob(jobID string) (*types.Job, error) {
	row := s.db.QueryRow(`SELECT id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
		attempt_count, max_retries, active_lease_id, checkpoint_json, output_manifest_json, promoted_path,
		error_message, created_at, updated_at, completed_at FROM jobs WHERE id = ?`, jobID)
	return scanJob(row)
}

// ListJobs returns jobs ordered newest first.
func (s *Store) ListJobs(limit int) ([]types.Job, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.Query(`SELECT id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
		attempt_count, max_retries, active_lease_id, checkpoint_json, output_manifest_json, promoted_path,
		error_message, created_at, updated_at, completed_at FROM jobs ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.Job, 0)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

// ListCompletedJobsWithPromotedPath returns all completed jobs that recorded a promoted_path
// (without the ListJobs limit) so startup recovery can retry leftover post-commit cleanup.
func (s *Store) ListCompletedJobsWithPromotedPath() ([]types.Job, error) {
	rows, err := s.db.Query(`SELECT id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
		attempt_count, max_retries, active_lease_id, checkpoint_json, output_manifest_json, promoted_path,
		error_message, created_at, updated_at, completed_at FROM jobs
		WHERE status = ? AND promoted_path != '' ORDER BY created_at DESC`, string(types.JobCompleted))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.Job, 0)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

// ActiveLeaseWorkerIDs returns the set of worker IDs currently holding an active or promoting lease.
func (s *Store) ActiveLeaseWorkerIDs() (map[string]bool, error) {
	rows, err := s.db.Query(`SELECT DISTINCT worker_id FROM leases WHERE state IN (?, ?)`,
		string(types.LeaseActive), string(types.LeasePromoting))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var wid string
		if err := rows.Scan(&wid); err != nil {
			return nil, err
		}
		out[wid] = true
	}
	return out, rows.Err()
}

// ActiveLeaseLoads returns fresh per-worker active slot and GPU occupancy for routing and telemetry.
func (s *Store) ActiveLeaseLoads(now time.Time) (map[string]types.WorkerLeaseLoad, error) {
	rows, err := s.db.Query(`SELECT l.worker_id, l.expires_at, j.requirements_json FROM leases l
		JOIN jobs j ON j.id = l.job_id
		WHERE l.state IN (?, ?)`,
		string(types.LeaseActive), string(types.LeasePromoting))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	loads := make(map[string]types.WorkerLeaseLoad)
	for rows.Next() {
		var workerID, expiry, raw string
		var req types.JobRequirements
		if err := rows.Scan(&workerID, &expiry, &raw); err != nil {
			return nil, err
		}
		if !parseTime(expiry).After(now) {
			continue
		}
		if err := json.Unmarshal([]byte(raw), &req); err != nil {
			return nil, fmt.Errorf("decode active job requirements: %w", err)
		}
		load := loads[workerID]
		load.ActiveSlots++
		if req.RequireGPU {
			load.GPUActive++
		}
		loads[workerID] = load
	}
	return loads, rows.Err()
}

// QueueFamilyRollups returns exact all-row lifecycle counts grouped by family.
func (s *Store) QueueFamilyRollups() (map[string]types.QueueFamilyRollup, error) {
	rows, err := s.db.Query(`SELECT family, status, COUNT(*) FROM jobs GROUP BY family, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]types.QueueFamilyRollup)
	for rows.Next() {
		var family, status string
		var count int
		if err := rows.Scan(&family, &status, &count); err != nil {
			return nil, err
		}
		rollup := out[family]
		switch types.JobStatus(status) {
		case types.JobQueued:
			rollup.Waiting += count
		case types.JobLeased, types.JobRunning:
			rollup.Running += count
		case types.JobPromoting:
			rollup.Publishing += count
		case types.JobCompleted:
			rollup.Completed += count
		case types.JobFailed:
			rollup.Failed += count
		}
		out[family] = rollup
	}
	return out, rows.Err()
}

// ListJobsPendingCleanup returns completed jobs whose post-commit cleanup has not yet succeeded.
func (s *Store) ListJobsPendingCleanup() ([]types.Job, error) {
	rows, err := s.db.Query(`SELECT id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
		attempt_count, max_retries, active_lease_id, checkpoint_json, output_manifest_json, promoted_path,
		error_message, created_at, updated_at, completed_at FROM jobs
		WHERE status = ? AND cleanup_pending = 1 ORDER BY created_at DESC`, string(types.JobCompleted))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.Job, 0)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

// MarkJobCleanupDone clears cleanup_pending for jobID once all post-commit cleanup succeeds.
func (s *Store) MarkJobCleanupDone(jobID string) error {
	_, err := s.db.Exec(`UPDATE jobs SET cleanup_pending = 0 WHERE id = ?`, jobID)
	return err
}

// GetJobDetail returns a job with its leases, artifacts, and recent logs.
func (s *Store) GetJobDetail(jobID string) (*types.JobDetail, error) {
	job, err := s.GetJob(jobID)
	if err != nil {
		return nil, err
	}
	leases, err := s.ListLeasesForJob(jobID)
	if err != nil {
		return nil, err
	}
	artifacts, err := s.ListArtifactsForJob(jobID)
	if err != nil {
		return nil, err
	}
	logs, err := s.ListLogsForJob(jobID, 500)
	if err != nil {
		return nil, err
	}
	return &types.JobDetail{
		Job:       *job,
		Leases:    leases,
		Artifacts: artifacts,
		Logs:      logs,
	}, nil
}

func scanJob(sc scanner) (*types.Job, error) {
	var j types.Job
	var family, status, specJSON, reqJSON, rpJSON, createdAt, updatedAt string
	var activeLease sql.NullInt64
	var checkpointJSON, manifestJSON, promotedPath, errMsg, completedAt sql.NullString

	err := sc.Scan(&j.ID, &family, &j.Adapter, &j.Name, &status, &specJSON, &reqJSON, &rpJSON,
		&j.AttemptCount, &j.MaxRetries, &activeLease, &checkpointJSON, &manifestJSON, &promotedPath,
		&errMsg, &createdAt, &updatedAt, &completedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	j.Family = types.WorkloadFamily(family)
	j.Status = types.JobStatus(status)
	j.Spec = json.RawMessage(specJSON)
	_ = json.Unmarshal([]byte(reqJSON), &j.Requirements)
	_ = json.Unmarshal([]byte(rpJSON), &j.RetryPolicy)
	if activeLease.Valid {
		v := activeLease.Int64
		j.ActiveLeaseID = &v
	}
	if checkpointJSON.Valid && checkpointJSON.String != "" {
		j.Checkpoint = json.RawMessage(checkpointJSON.String)
	}
	if manifestJSON.Valid && manifestJSON.String != "" {
		var m types.OutputManifest
		if json.Unmarshal([]byte(manifestJSON.String), &m) == nil {
			j.OutputManifest = &m
		}
	}
	if promotedPath.Valid {
		j.PromotedPath = promotedPath.String
	}
	if errMsg.Valid {
		j.ErrorMessage = errMsg.String
	}
	j.CreatedAt = parseTime(createdAt)
	j.UpdatedAt = parseTime(updatedAt)
	if completedAt.Valid && completedAt.String != "" {
		t := parseTime(completedAt.String)
		j.CompletedAt = &t
	}
	return &j, nil
}

// CancelJob cancels a queued or active job and marks its active lease expired/revoked.
func (s *Store) CancelJob(jobID, actor string, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var status string
	var activeLease sql.NullInt64
	err = tx.QueryRow(`SELECT status, active_lease_id FROM jobs WHERE id = ?`, jobID).Scan(&status, &activeLease)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if types.JobStatus(status) == types.JobCompleted || types.JobStatus(status) == types.JobCanceled || types.JobStatus(status) == types.JobPromoting {
		return ErrInvalidOperation
	}
	if activeLease.Valid {
		_, _ = tx.Exec(`UPDATE leases SET state = ?, ended_at = ? WHERE id = ? AND state = ?`,
			string(types.LeaseRevoked), fmtTime(now), activeLease.Int64, string(types.LeaseActive))
	}
	_, err = tx.Exec(`UPDATE jobs SET status = ?, active_lease_id = NULL, error_message = 'canceled by operator', updated_at = ? WHERE id = ?`,
		string(types.JobCanceled), fmtTime(now), jobID)
	if err != nil {
		return err
	}
	if err := appendAuditTx(tx, now, actor, "job.canceled", "job", jobID, nil); err != nil {
		return err
	}
	return tx.Commit()
}

// ClaimNextLease atomically finds the oldest queued job passing matchFn and assigns a monotonic lease_id.
func (s *Store) ClaimNextLease(workerID string, matchFn func(*types.Job) bool, now time.Time) (*types.Lease, *types.Job, error) {
	return s.claimNextLease(workerID, matchFn, now, false)
}

// ClaimNextLeaseWithCapacity enforces owner slot and GPU limits within the claim transaction.
func (s *Store) ClaimNextLeaseWithCapacity(workerID string, matchFn func(*types.Job) bool, now time.Time) (*types.Lease, *types.Job, error) {
	return s.claimNextLease(workerID, matchFn, now, true)
}

func (s *Store) claimNextLease(workerID string, matchFn func(*types.Job) bool, now time.Time, enforceCapacity bool) (*types.Lease, *types.Job, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()

	// Ensure worker exists and is not revoked.
	var revokedAt sql.NullString
	var consentJSON string
	if err := tx.QueryRow(`SELECT revoked_at, consent_json FROM workers WHERE id = ?`, workerID).Scan(&revokedAt, &consentJSON); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, ErrNotFound
		}
		return nil, nil, err
	}
	if revokedAt.Valid && revokedAt.String != "" {
		return nil, nil, ErrWorkerRevoked
	}
	var consent types.ConsentConfig
	if err := json.Unmarshal([]byte(consentJSON), &consent); err != nil {
		return nil, nil, fmt.Errorf("decode worker consent: %w", err)
	}
	activeRows, err := tx.Query(`SELECT l.expires_at, j.requirements_json FROM leases l JOIN jobs j ON j.id = l.job_id WHERE l.worker_id = ? AND l.state IN (?, ?)`, workerID, string(types.LeaseActive), string(types.LeasePromoting))
	if err != nil {
		return nil, nil, err
	}
	occupied := 0
	gpuOccupied := false
	for activeRows.Next() {
		var expiry, raw string
		var requirements types.JobRequirements
		if err := activeRows.Scan(&expiry, &raw); err != nil {
			activeRows.Close()
			return nil, nil, err
		}
		if !parseTime(expiry).After(now) {
			continue
		}
		if err := json.Unmarshal([]byte(raw), &requirements); err != nil {
			activeRows.Close()
			return nil, nil, fmt.Errorf("decode active job requirements: %w", err)
		}
		occupied++
		gpuOccupied = gpuOccupied || requirements.RequireGPU
	}
	if err := activeRows.Err(); err != nil {
		activeRows.Close()
		return nil, nil, err
	}
	activeRows.Close()
	if enforceCapacity && occupied >= consent.EffectiveMaxConcurrentJobs() {
		return nil, nil, nil
	}

	rows, err := tx.Query(`SELECT id, family, adapter, name, status, spec_json, requirements_json, retry_policy_json,
		attempt_count, max_retries, active_lease_id, checkpoint_json, output_manifest_json, promoted_path,
		error_message, created_at, updated_at, completed_at
		FROM jobs WHERE status = ? ORDER BY created_at ASC`, string(types.JobQueued))
	if err != nil {
		return nil, nil, err
	}
	var candidates []*types.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			rows.Close()
			return nil, nil, err
		}
		candidates = append(candidates, j)
	}
	rows.Close()

	var chosen *types.Job
	for _, j := range candidates {
		if !(enforceCapacity && j.Requirements.RequireGPU && gpuOccupied) && matchFn(j) {
			chosen = j
			break
		}
	}
	if chosen == nil {
		return nil, nil, nil
	}

	dur := time.Duration(chosen.RetryPolicy.LeaseDurationSec) * time.Second
	if dur <= 0 {
		dur = 60 * time.Second
	}
	expires := now.UTC().Add(dur)

	res, err := tx.Exec(`INSERT INTO leases (job_id, worker_id, state, staging_rel_path, granted_at, expires_at, last_heartbeat_at)
		VALUES (?, ?, ?, '', ?, ?, ?)`,
		chosen.ID, workerID, string(types.LeaseActive), fmtTime(now), fmtTime(expires), fmtTime(now))
	if err != nil {
		return nil, nil, err
	}
	leaseID, err := res.LastInsertId()
	if err != nil {
		return nil, nil, err
	}
	stagingRel := storage.StagingRelPath(chosen.ID, leaseID)
	if _, err := tx.Exec(`UPDATE leases SET staging_rel_path = ? WHERE id = ?`, stagingRel, leaseID); err != nil {
		return nil, nil, err
	}
	_, err = tx.Exec(`UPDATE jobs SET status = ?, active_lease_id = ?, attempt_count = attempt_count + 1, updated_at = ? WHERE id = ?`,
		string(types.JobLeased), leaseID, fmtTime(now), chosen.ID)
	if err != nil {
		return nil, nil, err
	}
	if err := appendAuditTx(tx, now, workerID, "lease.granted", "job", chosen.ID, map[string]any{
		"lease_id":   leaseID,
		"worker_id":  workerID,
		"expires_at": fmtTime(expires),
	}); err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}

	chosen.Status = types.JobLeased
	chosen.AttemptCount++
	chosen.ActiveLeaseID = &leaseID
	chosen.UpdatedAt = now.UTC()
	lease := &types.Lease{
		ID:              leaseID,
		JobID:           chosen.ID,
		WorkerID:        workerID,
		State:           types.LeaseActive,
		StagingRelPath:  stagingRel,
		GrantedAt:       now.UTC(),
		ExpiresAt:       expires,
		LastHeartbeatAt: now.UTC(),
	}
	return lease, chosen, nil
}

// GetLease retrieves a lease by ID.
func (s *Store) GetLease(leaseID int64) (*types.Lease, error) {
	row := s.db.QueryRow(`SELECT id, job_id, worker_id, state, staging_rel_path, granted_at, expires_at, last_heartbeat_at, ended_at, checkpoint_json
		FROM leases WHERE id = ?`, leaseID)
	return scanLease(row)
}

// ListLeasesForJob retrieves all leases issued for jobID ordered chronologically.
func (s *Store) ListLeasesForJob(jobID string) ([]types.Lease, error) {
	rows, err := s.db.Query(`SELECT id, job_id, worker_id, state, staging_rel_path, granted_at, expires_at, last_heartbeat_at, ended_at, checkpoint_json
		FROM leases WHERE job_id = ? ORDER BY id ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.Lease, 0)
	for rows.Next() {
		l, err := scanLease(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *l)
	}
	return out, rows.Err()
}

func scanLease(sc scanner) (*types.Lease, error) {
	var l types.Lease
	var state, grantedAt, expiresAt, lastHB string
	var endedAt, cp sql.NullString
	err := sc.Scan(&l.ID, &l.JobID, &l.WorkerID, &state, &l.StagingRelPath, &grantedAt, &expiresAt, &lastHB, &endedAt, &cp)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	l.State = types.LeaseState(state)
	l.GrantedAt = parseTime(grantedAt)
	l.ExpiresAt = parseTime(expiresAt)
	l.LastHeartbeatAt = parseTime(lastHB)
	if endedAt.Valid && endedAt.String != "" {
		t := parseTime(endedAt.String)
		l.EndedAt = &t
	}
	if cp.Valid && cp.String != "" {
		l.Checkpoint = json.RawMessage(cp.String)
	}
	return &l, nil
}

// ValidateActiveLease verifies that leaseID belongs to workerID, is still active, unexpired,
// and matches jobs.active_lease_id.
func (s *Store) ValidateActiveLease(leaseID int64, workerID string, now time.Time) (*types.Lease, *types.Job, error) {
	l, err := s.GetLease(leaseID)
	if err != nil {
		return nil, nil, err
	}
	if l.WorkerID != workerID || l.State != types.LeaseActive || !l.ExpiresAt.After(now.UTC()) {
		return nil, nil, ErrStaleLease
	}
	j, err := s.GetJob(l.JobID)
	if err != nil {
		return nil, nil, err
	}
	if j.ActiveLeaseID == nil || *j.ActiveLeaseID != leaseID {
		return nil, nil, ErrStaleLease
	}
	if j.Status != types.JobLeased && j.Status != types.JobRunning {
		return nil, nil, ErrStaleLease
	}
	return l, j, nil
}

// ValidateLeaseForCompletion allows completion retries for active, promoting, and already-completed
// leases belonging to workerID. Already-completed leases return ErrAlreadyCompleted so callers can
// respond idempotently with 200 OK.
func (s *Store) ValidateLeaseForCompletion(leaseID int64, workerID string, now time.Time) (*types.Lease, *types.Job, error) {
	l, err := s.GetLease(leaseID)
	if err != nil {
		return nil, nil, err
	}
	if l.WorkerID != workerID {
		return nil, nil, ErrStaleLease
	}
	j, err := s.GetJob(l.JobID)
	if err != nil {
		return nil, nil, err
	}
	if l.State == types.LeaseCompleted && j.Status == types.JobCompleted {
		return l, j, ErrAlreadyCompleted
	}
	if l.State == types.LeasePromoting && j.ActiveLeaseID != nil && *j.ActiveLeaseID == leaseID && j.Status == types.JobPromoting {
		return l, j, nil
	}
	if l.State == types.LeaseActive && l.ExpiresAt.After(now.UTC()) && j.ActiveLeaseID != nil && *j.ActiveLeaseID == leaseID &&
		(j.Status == types.JobLeased || j.Status == types.JobRunning) {
		return l, j, nil
	}
	return nil, nil, ErrStaleLease
}

// HeartbeatLease renews an active lease and persists optional checkpoints and logs.
func (s *Store) HeartbeatLease(leaseID int64, workerID string, checkpoint json.RawMessage, logs []types.LogChunk, now time.Time) (expiresAt time.Time, cancel bool, err error) {
	tx, err := s.db.Begin()
	if err != nil {
		return time.Time{}, false, err
	}
	defer tx.Rollback()

	var jobID, lWorker, state, expStr string
	err = tx.QueryRow(`SELECT job_id, worker_id, state, expires_at FROM leases WHERE id = ?`, leaseID).
		Scan(&jobID, &lWorker, &state, &expStr)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, ErrStaleLease
	}
	if err != nil {
		return time.Time{}, false, err
	}
	if lWorker != workerID || types.LeaseState(state) != types.LeaseActive || !parseTime(expStr).After(now.UTC()) {
		return time.Time{}, false, ErrStaleLease
	}

	var jobStatus, rpJSON string
	var activeLease sql.NullInt64
	if err := tx.QueryRow(`SELECT status, active_lease_id, retry_policy_json FROM jobs WHERE id = ?`, jobID).
		Scan(&jobStatus, &activeLease, &rpJSON); err != nil {
		return time.Time{}, false, err
	}
	if types.JobStatus(jobStatus) == types.JobCanceled {
		return time.Time{}, true, tx.Commit()
	}
	if !activeLease.Valid || activeLease.Int64 != leaseID {
		return time.Time{}, false, ErrStaleLease
	}

	var rp types.RetryPolicy
	_ = json.Unmarshal([]byte(rpJSON), &rp)
	dur := time.Duration(rp.LeaseDurationSec) * time.Second
	if dur <= 0 {
		dur = 60 * time.Second
	}
	newExp := now.UTC().Add(dur)

	if len(checkpoint) > 0 {
		_, err = tx.Exec(`UPDATE leases SET last_heartbeat_at = ?, expires_at = ?, checkpoint_json = ? WHERE id = ?`,
			fmtTime(now), fmtTime(newExp), string(checkpoint), leaseID)
		if err != nil {
			return time.Time{}, false, err
		}
		_, err = tx.Exec(`UPDATE jobs SET status = ?, checkpoint_json = ?, updated_at = ? WHERE id = ?`,
			string(types.JobRunning), string(checkpoint), fmtTime(now), jobID)
	} else {
		_, err = tx.Exec(`UPDATE leases SET last_heartbeat_at = ?, expires_at = ? WHERE id = ?`,
			fmtTime(now), fmtTime(newExp), leaseID)
		if err != nil {
			return time.Time{}, false, err
		}
		_, err = tx.Exec(`UPDATE jobs SET status = ?, updated_at = ? WHERE id = ?`,
			string(types.JobRunning), fmtTime(now), jobID)
	}
	if err != nil {
		return time.Time{}, false, err
	}
	if err := insertLogsTx(tx, jobID, leaseID, logs, now); err != nil {
		return time.Time{}, false, err
	}
	return newExp, false, tx.Commit()
}

// BeginPromotion transitions an active lease into two-phase promotion before outputs are published
// to their destination path, preventing concurrent cancellation or lease expiry races.
func (s *Store) BeginPromotion(leaseID int64, workerID string, manifest *types.OutputManifest, promotedPath string, logs []types.LogChunk, now time.Time) (string, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	var jobID, lWorker, state, expStr string
	err = tx.QueryRow(`SELECT job_id, worker_id, state, expires_at FROM leases WHERE id = ?`, leaseID).
		Scan(&jobID, &lWorker, &state, &expStr)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrStaleLease
	}
	if err != nil {
		return "", err
	}
	if lWorker != workerID {
		return "", ErrStaleLease
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if types.LeaseState(state) == types.LeaseCompleted {
		return jobID, ErrAlreadyCompleted
	}
	if types.LeaseState(state) == types.LeasePromoting {
		var storedManifestJSON, storedPromotedPath string
		if err := tx.QueryRow(`SELECT output_manifest_json, promoted_path FROM jobs WHERE id = ?`, jobID).
			Scan(&storedManifestJSON, &storedPromotedPath); err != nil {
			return "", err
		}
		if storedPromotedPath != "" && promotedPath != "" && storedPromotedPath != promotedPath {
			return "", ErrInvalidOperation
		}
		if storedManifestJSON != "" && manifest != nil {
			var stored types.OutputManifest
			if err := json.Unmarshal([]byte(storedManifestJSON), &stored); err == nil {
				if !outputManifestsEqual(&stored, manifest) {
					return "", ErrInvalidOperation
				}
			}
		}
		return jobID, nil
	}
	if types.LeaseState(state) != types.LeaseActive || !parseTime(expStr).After(now.UTC()) {
		return "", ErrStaleLease
	}

	var jobStatus string
	var activeLease sql.NullInt64
	if err := tx.QueryRow(`SELECT status, active_lease_id FROM jobs WHERE id = ?`, jobID).Scan(&jobStatus, &activeLease); err != nil {
		return "", err
	}
	if !activeLease.Valid || activeLease.Int64 != leaseID {
		return "", ErrStaleLease
	}
	if types.JobStatus(jobStatus) != types.JobLeased && types.JobStatus(jobStatus) != types.JobRunning {
		return "", ErrStaleLease
	}

	var manifestJSON string
	if manifest != nil {
		b, _ := json.Marshal(manifest)
		manifestJSON = string(b)
	}
	if _, err := tx.Exec(`UPDATE leases SET state = ?, last_heartbeat_at = ? WHERE id = ?`,
		string(types.LeasePromoting), fmtTime(now), leaseID); err != nil {
		return "", err
	}
	if _, err := tx.Exec(`UPDATE jobs SET status = ?, output_manifest_json = ?, promoted_path = ?, updated_at = ? WHERE id = ?`,
		string(types.JobPromoting), manifestJSON, promotedPath, fmtTime(now), jobID); err != nil {
		return "", err
	}
	if err := insertLogsTx(tx, jobID, leaseID, logs, now); err != nil {
		return "", err
	}
	if err := appendAuditTx(tx, now, workerID, "promotion.started", "job", jobID, map[string]any{
		"lease_id":      leaseID,
		"promoted_path": promotedPath,
	}); err != nil {
		return "", err
	}
	return jobID, tx.Commit()
}

// FinalizePromotion commits a LeasePromoting/JobPromoting record to completed after outputs are on disk.
func (s *Store) FinalizePromotion(leaseID int64, workerID string, manifest *types.OutputManifest, promotedPath string, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var jobID, lWorker, state string
	err = tx.QueryRow(`SELECT job_id, worker_id, state FROM leases WHERE id = ?`, leaseID).
		Scan(&jobID, &lWorker, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStaleLease
	}
	if err != nil {
		return err
	}
	if lWorker != workerID {
		return ErrStaleLease
	}
	if types.LeaseState(state) == types.LeaseCompleted {
		return nil
	}
	if types.LeaseState(state) != types.LeasePromoting {
		return ErrStaleLease
	}

	var jobStatus string
	var activeLease sql.NullInt64
	if err := tx.QueryRow(`SELECT status, active_lease_id FROM jobs WHERE id = ?`, jobID).Scan(&jobStatus, &activeLease); err != nil {
		return err
	}
	if !activeLease.Valid || activeLease.Int64 != leaseID || types.JobStatus(jobStatus) != types.JobPromoting {
		return ErrStaleLease
	}

	var existingArtifacts int
	if err := tx.QueryRow(`SELECT COUNT(1) FROM artifacts WHERE job_id = ? AND lease_id = ?`, jobID, leaseID).Scan(&existingArtifacts); err != nil {
		return err
	}
	var manifestJSON string
	if manifest != nil {
		b, _ := json.Marshal(manifest)
		manifestJSON = string(b)
		if existingArtifacts == 0 {
			for _, ent := range manifest.Entries {
				artPath := ent.LogicalPath
				if artPath == "" && promotedPath != "" {
					artPath = filepath.Join(promotedPath, filepath.FromSlash(ent.RelPath))
				}
				_, err = tx.Exec(`INSERT INTO artifacts (id, job_id, lease_id, name, kind, storage_path, logical_path, sha256, size_bytes, promoted, created_at)
					VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)`,
					randomID("art"), jobID, leaseID, ent.Name, ent.Kind, artPath, ent.LogicalPath, ent.SHA256, ent.SizeBytes, fmtTime(now))
				if err != nil {
					return err
				}
			}
		}
	}

	if _, err := tx.Exec(`UPDATE leases SET state = ?, ended_at = ? WHERE id = ?`,
		string(types.LeaseCompleted), fmtTime(now), leaseID); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE jobs SET status = ?, output_manifest_json = ?, promoted_path = ?, cleanup_pending = 1, error_message = '', updated_at = ?, completed_at = ? WHERE id = ?`,
		string(types.JobCompleted), manifestJSON, promotedPath, fmtTime(now), fmtTime(now), jobID); err != nil {
		return err
	}
	if err := appendAuditTx(tx, now, workerID, "job.completed", "job", jobID, map[string]any{
		"lease_id":      leaseID,
		"promoted_path": promotedPath,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// AbortPromotion rolls a LeasePromoting/JobPromoting record back to queued (if retryable) or failed.
func (s *Store) AbortPromotion(leaseID int64, actor, errMsg string, retryable bool, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var jobID, state string
	err = tx.QueryRow(`SELECT job_id, state FROM leases WHERE id = ?`, leaseID).Scan(&jobID, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStaleLease
	}
	if err != nil {
		return err
	}
	if types.LeaseState(state) != types.LeasePromoting {
		return ErrStaleLease
	}

	var rpJSON string
	var attemptCount, maxRetries int
	if err := tx.QueryRow(`SELECT retry_policy_json, attempt_count, max_retries FROM jobs WHERE id = ?`, jobID).
		Scan(&rpJSON, &attemptCount, &maxRetries); err != nil {
		return err
	}
	var rp types.RetryPolicy
	_ = json.Unmarshal([]byte(rpJSON), &rp)

	if _, err := tx.Exec(`UPDATE leases SET state = ?, ended_at = ? WHERE id = ?`,
		string(types.LeaseFailed), fmtTime(now), leaseID); err != nil {
		return err
	}
	nextStatus := types.JobFailed
	if retryable && rp.RetrySafe && attemptCount <= maxRetries {
		nextStatus = types.JobQueued
	}
	if _, err := tx.Exec(`UPDATE jobs SET status = ?, active_lease_id = NULL, output_manifest_json = '', promoted_path = '', error_message = ?, updated_at = ? WHERE id = ?`,
		string(nextStatus), errMsg, fmtTime(now), jobID); err != nil {
		return err
	}
	if err := appendAuditTx(tx, now, actor, "promotion.aborted", "job", jobID, map[string]any{
		"lease_id": leaseID,
		"error":    errMsg,
		"requeued": nextStatus == types.JobQueued,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// ListPendingPromotions returns all jobs left in JobPromoting so startup recovery can reconcile them.
func (s *Store) ListPendingPromotions() ([]PendingPromotion, error) {
	rows, err := s.db.Query(`SELECT j.id, l.id, l.worker_id, l.staging_rel_path, j.promoted_path, j.output_manifest_json
		FROM jobs j
		JOIN leases l ON j.active_lease_id = l.id
		WHERE j.status = ? AND l.state = ?`,
		string(types.JobPromoting), string(types.LeasePromoting))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PendingPromotion
	for rows.Next() {
		var p PendingPromotion
		var manifestJSON sql.NullString
		if err := rows.Scan(&p.JobID, &p.LeaseID, &p.WorkerID, &p.StagingRelPath, &p.PromotedPath, &manifestJSON); err != nil {
			return nil, err
		}
		if manifestJSON.Valid && manifestJSON.String != "" {
			var m types.OutputManifest
			if err := json.Unmarshal([]byte(manifestJSON.String), &m); err == nil {
				p.Manifest = &m
			}
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// CompleteLease atomically verifies the active lease fencing token, records promoted artifacts,
// and marks the job completed. Stale or duplicate completions return ErrStaleLease.
func (s *Store) CompleteLease(leaseID int64, workerID string, manifest *types.OutputManifest, promotedPath string, logs []types.LogChunk, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var jobID, lWorker, state, expStr string
	err = tx.QueryRow(`SELECT job_id, worker_id, state, expires_at FROM leases WHERE id = ?`, leaseID).
		Scan(&jobID, &lWorker, &state, &expStr)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStaleLease
	}
	if err != nil {
		return err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if lWorker != workerID || types.LeaseState(state) != types.LeaseActive || !parseTime(expStr).After(now.UTC()) {
		return ErrStaleLease
	}

	var jobStatus string
	var activeLease sql.NullInt64
	if err := tx.QueryRow(`SELECT status, active_lease_id FROM jobs WHERE id = ?`, jobID).Scan(&jobStatus, &activeLease); err != nil {
		return err
	}
	if !activeLease.Valid || activeLease.Int64 != leaseID {
		return ErrStaleLease
	}
	if types.JobStatus(jobStatus) != types.JobLeased && types.JobStatus(jobStatus) != types.JobRunning {
		return ErrStaleLease
	}

	var manifestJSON string
	if manifest != nil {
		b, _ := json.Marshal(manifest)
		manifestJSON = string(b)
		for _, ent := range manifest.Entries {
			artPath := ent.LogicalPath
			if artPath == "" && promotedPath != "" {
				artPath = filepath.Join(promotedPath, filepath.FromSlash(ent.RelPath))
			}
			_, err = tx.Exec(`INSERT INTO artifacts (id, job_id, lease_id, name, kind, storage_path, logical_path, sha256, size_bytes, promoted, created_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)`,
				randomID("art"), jobID, leaseID, ent.Name, ent.Kind, artPath, ent.LogicalPath, ent.SHA256, ent.SizeBytes, fmtTime(now))
			if err != nil {
				return err
			}
		}
	}

	cleanupPending := 0
	if promotedPath != "" {
		cleanupPending = 1
	}
	if _, err := tx.Exec(`UPDATE leases SET state = ?, ended_at = ? WHERE id = ?`,
		string(types.LeaseCompleted), fmtTime(now), leaseID); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE jobs SET status = ?, output_manifest_json = ?, promoted_path = ?, cleanup_pending = ?, error_message = '', updated_at = ?, completed_at = ? WHERE id = ?`,
		string(types.JobCompleted), manifestJSON, promotedPath, cleanupPending, fmtTime(now), fmtTime(now), jobID); err != nil {
		return err
	}
	if err := insertLogsTx(tx, jobID, leaseID, logs, now); err != nil {
		return err
	}
	if err := appendAuditTx(tx, now, workerID, "job.completed", "job", jobID, map[string]any{
		"lease_id":      leaseID,
		"promoted_path": promotedPath,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// YieldLease releases capacity due to owner activity or pause, saving checkpoints when available.
func (s *Store) YieldLease(leaseID int64, workerID, reason string, checkpoint json.RawMessage, logs []types.LogChunk, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var jobID, lWorker, state string
	err = tx.QueryRow(`SELECT job_id, worker_id, state FROM leases WHERE id = ?`, leaseID).
		Scan(&jobID, &lWorker, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStaleLease
	}
	if err != nil {
		return err
	}
	if lWorker != workerID || types.LeaseState(state) != types.LeaseActive {
		return ErrStaleLease
	}

	var rpJSON string
	var attemptCount, maxRetries int
	var activeLease sql.NullInt64
	if err := tx.QueryRow(`SELECT retry_policy_json, attempt_count, max_retries, active_lease_id FROM jobs WHERE id = ?`, jobID).
		Scan(&rpJSON, &attemptCount, &maxRetries, &activeLease); err != nil {
		return err
	}
	if !activeLease.Valid || activeLease.Int64 != leaseID {
		return ErrStaleLease
	}

	var rp types.RetryPolicy
	_ = json.Unmarshal([]byte(rpJSON), &rp)

	cpStr := ""
	if len(checkpoint) > 0 {
		cpStr = string(checkpoint)
	}
	if _, err := tx.Exec(`UPDATE leases SET state = ?, ended_at = ?, checkpoint_json = ? WHERE id = ?`,
		string(types.LeaseYielded), fmtTime(now), cpStr, leaseID); err != nil {
		return err
	}
	if err := insertLogsTx(tx, jobID, leaseID, logs, now); err != nil {
		return err
	}

	canRequeue := (rp.SupportsCheckpoints && len(checkpoint) > 0) || (rp.RetrySafe && attemptCount <= maxRetries)
	if canRequeue {
		if len(checkpoint) > 0 {
			_, err = tx.Exec(`UPDATE jobs SET status = ?, active_lease_id = NULL, checkpoint_json = ?, error_message = ?, updated_at = ? WHERE id = ?`,
				string(types.JobQueued), cpStr, "yielded: "+reason, fmtTime(now), jobID)
		} else {
			_, err = tx.Exec(`UPDATE jobs SET status = ?, active_lease_id = NULL, error_message = ?, updated_at = ? WHERE id = ?`,
				string(types.JobQueued), "yielded: "+reason, fmtTime(now), jobID)
		}
	} else {
		_, err = tx.Exec(`UPDATE jobs SET status = ?, active_lease_id = NULL, error_message = ?, updated_at = ? WHERE id = ?`,
			string(types.JobYielded), "yielded without retry/checkpoint: "+reason, fmtTime(now), jobID)
	}
	if err != nil {
		return err
	}
	if err := appendAuditTx(tx, now, workerID, "lease.yielded", "job", jobID, map[string]any{
		"lease_id":   leaseID,
		"reason":     reason,
		"requeued":   canRequeue,
		"checkpoint": len(checkpoint) > 0,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// FailLease records a lease failure and re-queues retry-safe jobs with remaining retry budget.
func (s *Store) FailLease(leaseID int64, workerID, errMsg string, retryable bool, logs []types.LogChunk, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var jobID, lWorker, state string
	err = tx.QueryRow(`SELECT job_id, worker_id, state FROM leases WHERE id = ?`, leaseID).
		Scan(&jobID, &lWorker, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStaleLease
	}
	if err != nil {
		return err
	}
	if lWorker != workerID || types.LeaseState(state) != types.LeaseActive {
		return ErrStaleLease
	}

	var rpJSON string
	var attemptCount, maxRetries int
	var activeLease sql.NullInt64
	if err := tx.QueryRow(`SELECT retry_policy_json, attempt_count, max_retries, active_lease_id FROM jobs WHERE id = ?`, jobID).
		Scan(&rpJSON, &attemptCount, &maxRetries, &activeLease); err != nil {
		return err
	}
	if !activeLease.Valid || activeLease.Int64 != leaseID {
		return ErrStaleLease
	}

	var rp types.RetryPolicy
	_ = json.Unmarshal([]byte(rpJSON), &rp)

	if _, err := tx.Exec(`UPDATE leases SET state = ?, ended_at = ? WHERE id = ?`,
		string(types.LeaseFailed), fmtTime(now), leaseID); err != nil {
		return err
	}
	if err := insertLogsTx(tx, jobID, leaseID, logs, now); err != nil {
		return err
	}

	requeue := retryable && rp.RetrySafe && attemptCount <= maxRetries
	nextStatus := types.JobFailed
	if requeue {
		nextStatus = types.JobQueued
	}
	if _, err := tx.Exec(`UPDATE jobs SET status = ?, active_lease_id = NULL, error_message = ?, updated_at = ? WHERE id = ?`,
		string(nextStatus), errMsg, fmtTime(now), jobID); err != nil {
		return err
	}
	if err := appendAuditTx(tx, now, workerID, "lease.failed", "job", jobID, map[string]any{
		"lease_id": leaseID,
		"error":    errMsg,
		"requeued": requeue,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// ExpireStaleLeases marks expired active leases as expired, re-queues eligible jobs, and returns
// their staging relative paths for garbage collection.
func (s *Store) ExpireStaleLeases(now time.Time) (staleStaging []string, expiredCount int, err error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()

	rows, err := tx.Query(`SELECT id, job_id, staging_rel_path, expires_at FROM leases WHERE state = ?`,
		string(types.LeaseActive))
	if err != nil {
		return nil, 0, err
	}
	type candidate struct {
		id      int64
		jobID   string
		staging string
		expires time.Time
	}
	var expired []candidate
	for rows.Next() {
		var c candidate
		var expStr string
		if err := rows.Scan(&c.id, &c.jobID, &c.staging, &expStr); err != nil {
			rows.Close()
			return nil, 0, err
		}
		c.expires = parseTime(expStr)
		if !c.expires.After(now.UTC()) {
			expired = append(expired, c)
		}
	}
	rows.Close()

	for _, c := range expired {
		if _, err := tx.Exec(`UPDATE leases SET state = ?, ended_at = ? WHERE id = ?`,
			string(types.LeaseExpired), fmtTime(now), c.id); err != nil {
			return nil, 0, err
		}
		if err := requeueOrFailJobTx(tx, c.jobID, "lease expired", now); err != nil {
			return nil, 0, err
		}
		if c.staging != "" {
			staleStaging = append(staleStaging, c.staging)
		}
		expiredCount++
		_ = appendAuditTx(tx, now, "coordinator", "lease.expired", "job", c.jobID, map[string]any{
			"lease_id": c.id,
		})
	}
	return staleStaging, expiredCount, tx.Commit()
}

func requeueOrFailJobTx(tx *sql.Tx, jobID, reason string, now time.Time) error {
	var status, rpJSON string
	var attemptCount, maxRetries int
	err := tx.QueryRow(`SELECT status, retry_policy_json, attempt_count, max_retries FROM jobs WHERE id = ?`, jobID).
		Scan(&status, &rpJSON, &attemptCount, &maxRetries)
	if err != nil {
		return err
	}
	if types.JobStatus(status) == types.JobCompleted || types.JobStatus(status) == types.JobCanceled || types.JobStatus(status) == types.JobPromoting {
		return nil
	}
	var rp types.RetryPolicy
	_ = json.Unmarshal([]byte(rpJSON), &rp)
	nextStatus := types.JobFailed
	if rp.RetrySafe && attemptCount <= maxRetries {
		nextStatus = types.JobQueued
	}
	_, err = tx.Exec(`UPDATE jobs SET status = ?, active_lease_id = NULL, error_message = ?, updated_at = ? WHERE id = ?`,
		string(nextStatus), reason, fmtTime(now), jobID)
	return err
}

// ListArtifactsForJob returns promoted artifacts recorded for a job.
func (s *Store) ListArtifactsForJob(jobID string) ([]types.ArtifactEntry, error) {
	rows, err := s.db.Query(`SELECT name, kind, storage_path, logical_path, sha256, size_bytes FROM artifacts WHERE job_id = ? ORDER BY name ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.ArtifactEntry, 0)
	for rows.Next() {
		var a types.ArtifactEntry
		var lp sql.NullString
		if err := rows.Scan(&a.Name, &a.Kind, &a.RelPath, &lp, &a.SHA256, &a.SizeBytes); err != nil {
			return nil, err
		}
		if lp.Valid {
			a.LogicalPath = lp.String
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// ListLogsForJob returns recent log lines for a job.
func (s *Store) ListLogsForJob(jobID string, limit int) ([]types.LogChunk, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.Query(`SELECT stream, content, created_at FROM job_logs WHERE job_id = ? ORDER BY id ASC LIMIT ?`, jobID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.LogChunk, 0)
	for rows.Next() {
		var lc types.LogChunk
		var ts string
		if err := rows.Scan(&lc.Stream, &lc.Content, &ts); err != nil {
			return nil, err
		}
		lc.CreatedAt = parseTime(ts)
		out = append(out, lc)
	}
	return out, rows.Err()
}

func insertLogsTx(tx *sql.Tx, jobID string, leaseID int64, logs []types.LogChunk, now time.Time) error {
	for _, lc := range logs {
		if lc.Content == "" {
			continue
		}
		ts := lc.CreatedAt
		if ts.IsZero() {
			ts = now
		}
		stream := lc.Stream
		if stream == "" {
			stream = "stdout"
		}
		if _, err := tx.Exec(`INSERT INTO job_logs (job_id, lease_id, stream, content, created_at) VALUES (?, ?, ?, ?, ?)`,
			jobID, leaseID, stream, lc.Content, fmtTime(ts)); err != nil {
			return err
		}
	}
	return nil
}

// PruneOldLogs deletes task logs older than retentionDays while preserving jobs metadata indefinitely.
func (s *Store) PruneOldLogs(retentionDays int, now time.Time) (int64, error) {
	if retentionDays < 14 {
		retentionDays = 14
	}
	cutoff := now.UTC().Add(-time.Duration(retentionDays) * 24 * time.Hour)
	res, err := s.db.Exec(`DELETE FROM job_logs WHERE created_at < ?`, fmtTime(cutoff))
	if err != nil {
		return 0, err
	}
	deleted, _ := res.RowsAffected()
	_ = s.AppendAudit("coordinator", "logs.pruned", "job_logs", fmt.Sprintf("%dd", retentionDays), map[string]any{
		"deleted": deleted,
		"cutoff":  fmtTime(cutoff),
	}, now)
	return deleted, nil
}

// InsertLogForTest inserts a timestamped log chunk directly (used by retention pruning tests).
func (s *Store) InsertLog(jobID string, leaseID int64, stream, content string, ts time.Time) error {
	_, err := s.db.Exec(`INSERT INTO job_logs (job_id, lease_id, stream, content, created_at) VALUES (?, ?, ?, ?, ?)`,
		jobID, leaseID, stream, content, fmtTime(ts))
	return err
}

func upsertServicesTx(tx *sql.Tx, workerID string, svcs []types.ServiceRegistration, now time.Time) error {
	seen := make(map[string]struct{}, len(svcs))
	for _, svc := range svcs {
		if svc.Name == "" || svc.EndpointURL == "" {
			continue
		}
		seen[svc.Name] = struct{}{}
		enabled := 0
		if svc.EnabledByOwner {
			enabled = 1
		}
		hs := svc.HealthStatus
		if hs == "" {
			hs = "unhealthy"
		}
		drain := svc.DrainWindowSec
		if drain <= 0 {
			drain = 15
		}
		meta := ""
		if len(svc.Metadata) > 0 {
			meta = string(svc.Metadata)
		}
		_, err := tx.Exec(`INSERT INTO services (name, worker_id, enabled_by_owner, endpoint_url, health_status, last_health_check_at, drain_window_sec, metadata_json)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(name, worker_id) DO UPDATE SET
				enabled_by_owner = excluded.enabled_by_owner,
				endpoint_url = excluded.endpoint_url,
				health_status = excluded.health_status,
				drain_window_sec = excluded.drain_window_sec,
				metadata_json = excluded.metadata_json`,
			svc.Name, workerID, enabled, svc.EndpointURL, hs, fmtTime(now), drain, meta)
		if err != nil {
			return err
		}
	}
	// Mark previously registered services omitted from heartbeat as disabled/stopped.
	rows, err := tx.Query(`SELECT name FROM services WHERE worker_id = ?`, workerID)
	if err != nil {
		return err
	}
	var existing []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err == nil {
			existing = append(existing, n)
		}
	}
	rows.Close()
	for _, name := range existing {
		if _, ok := seen[name]; !ok {
			_, _ = tx.Exec(`UPDATE services SET enabled_by_owner = 0, health_status = 'stopped' WHERE worker_id = ? AND name = ?`,
				workerID, name)
		}
	}
	return nil
}

// UpdateServiceHealth updates the health status recorded for a worker service replica.
func (s *Store) UpdateServiceHealth(name, workerID, healthStatus string, now time.Time) error {
	_, err := s.db.Exec(`UPDATE services SET health_status = ?, last_health_check_at = ? WHERE name = ? AND worker_id = ?`,
		healthStatus, fmtTime(now), name, workerID)
	return err
}

// ListServices returns all registered service replicas.
func (s *Store) ListServices() ([]types.ServiceRegistration, error) {
	rows, err := s.db.Query(`SELECT name, worker_id, enabled_by_owner, endpoint_url, health_status, last_health_check_at, drain_window_sec, metadata_json
		FROM services ORDER BY name ASC, worker_id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.ServiceRegistration, 0)
	for rows.Next() {
		var sr types.ServiceRegistration
		var enabled int
		var lastCheck, meta sql.NullString
		if err := rows.Scan(&sr.Name, &sr.WorkerID, &enabled, &sr.EndpointURL, &sr.HealthStatus, &lastCheck, &sr.DrainWindowSec, &meta); err != nil {
			return nil, err
		}
		sr.EnabledByOwner = enabled == 1
		if lastCheck.Valid && lastCheck.String != "" {
			t := parseTime(lastCheck.String)
			sr.LastCheckAt = &t
		}
		if meta.Valid && meta.String != "" {
			sr.Metadata = json.RawMessage(meta.String)
		}
		out = append(out, sr)
	}
	return out, rows.Err()
}

// AppendAudit appends a security-relevant event to audit_logs.
func (s *Store) AppendAudit(actor, action, targetType, targetID string, details any, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := appendAuditTx(tx, now, actor, action, targetType, targetID, details); err != nil {
		return err
	}
	return tx.Commit()
}

func appendAuditTx(tx *sql.Tx, now time.Time, actor, action, targetType, targetID string, details any) error {
	var dj string
	if details != nil {
		if b, err := json.Marshal(details); err == nil {
			dj = string(b)
		}
	}
	_, err := tx.Exec(`INSERT INTO audit_logs (timestamp, actor, action, target_type, target_id, details_json) VALUES (?, ?, ?, ?, ?, ?)`,
		fmtTime(now), actor, action, targetType, targetID, dj)
	return err
}

// ListAudit returns the most recent audit events.
func (s *Store) ListAudit(limit int) ([]types.AuditEvent, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.Query(`SELECT id, timestamp, actor, action, target_type, target_id, details_json FROM audit_logs ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]types.AuditEvent, 0)
	for rows.Next() {
		var ev types.AuditEvent
		var ts string
		var dj sql.NullString
		if err := rows.Scan(&ev.ID, &ts, &ev.Actor, &ev.Action, &ev.TargetType, &ev.TargetID, &dj); err != nil {
			return nil, err
		}
		ev.Timestamp = parseTime(ts)
		if dj.Valid && dj.String != "" {
			ev.Details = json.RawMessage(dj.String)
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// BackupTo creates a consistent online SQLite snapshot using VACUUM INTO and verifies integrity.
func (s *Store) BackupTo(destPath string) error {
	absDest, err := filepath.Abs(destPath)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(absDest), 0o700); err != nil {
		return err
	}
	_ = os.Remove(absDest)
	escaped := strings.ReplaceAll(filepath.ToSlash(absDest), "'", "''")
	if _, err := s.db.Exec(fmt.Sprintf("VACUUM INTO '%s';", escaped)); err != nil {
		return fmt.Errorf("vacuum into: %w", err)
	}
	return VerifySQLiteIntegrity(absDest)
}

// VerifySQLiteIntegrity runs PRAGMA integrity_check on a SQLite file.
func VerifySQLiteIntegrity(dbPath string) error {
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?mode=ro")
	if err != nil {
		return err
	}
	defer db.Close()
	var result string
	if err := db.QueryRow("PRAGMA integrity_check;").Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("sqlite integrity_check failed: %s", result)
	}
	return nil
}

// RestoreFrom verifies backupPath and atomically replaces liveDBPath (removing stale WAL/SHM files).
func RestoreFrom(backupPath, liveDBPath string) error {
	if err := VerifySQLiteIntegrity(backupPath); err != nil {
		return fmt.Errorf("backup verification failed: %w", err)
	}
	data, err := os.ReadFile(backupPath)
	if err != nil {
		return fmt.Errorf("read backup: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(liveDBPath), 0o700); err != nil {
		return err
	}
	tmp := liveDBPath + ".restore_tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write temp restore file: %w", err)
	}
	if err := VerifySQLiteIntegrity(tmp); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("restored temp verification failed: %w", err)
	}
	_ = os.Remove(liveDBPath + "-wal")
	_ = os.Remove(liveDBPath + "-shm")
	if err := os.Rename(tmp, liveDBPath); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("atomic replace db: %w", err)
	}
	return VerifySQLiteIntegrity(liveDBPath)
}

func outputManifestsEqual(a, b *types.OutputManifest) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.JobID != b.JobID || a.LeaseID != b.LeaseID || a.Kind != b.Kind ||
		a.StagingLogical != b.StagingLogical || a.DestinationDir != b.DestinationDir ||
		len(a.Entries) != len(b.Entries) {
		return false
	}
	for i := range a.Entries {
		ea, eb := a.Entries[i], b.Entries[i]
		if ea.Name != eb.Name || ea.Kind != eb.Kind || ea.RelPath != eb.RelPath ||
			ea.LogicalPath != eb.LogicalPath || ea.SizeBytes != eb.SizeBytes ||
			!strings.EqualFold(ea.SHA256, eb.SHA256) {
			return false
		}
	}
	return true
}
