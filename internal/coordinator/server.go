package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"columbina/internal/adapters"
	"columbina/internal/dashboard"
	"columbina/internal/pki"
	"columbina/internal/scheduler"
	"columbina/internal/services"
	"columbina/internal/storage"
	"columbina/internal/store"
	"columbina/internal/types"
)

const (
	maxSmallArtifactBytes = 50 * 1024 * 1024 // 50 MB hard cap for coordinator HTTP artifacts
	defaultStaleWorker    = 30 * time.Second
)

// Config configures the Columbina coordinator server.
type Config struct {
	DataDir                  string
	MTLSListen               string
	AdminListen              string
	ExtraSANs                []string
	SharedMounts             map[string]string
	RetentionDays            int
	AllowNetworkSQLiteUnsafe bool
	SweepInterval            time.Duration
	HealthCheckInterval      time.Duration
	StaleWorkerAfter         time.Duration
	ExecutionPolicy          types.ExecutionPolicy
	RemoteFallbackWait       time.Duration
	RemoteFallbackSet        bool
	LocalWorkerEnabled       bool
	LocalWorkerCPUCap        int
	LocalWorkerMemoryMB      int
	LocalWorkerMaxCPUPercent int
}

type jobLockEntry struct {
	mu   sync.Mutex
	refs int
}

// Server hosts both the mTLS worker control-plane server and the local admin/dashboard server.
type Server struct {
	cfg                      Config
	ca                       *pki.LocalCA
	store                    *store.Store
	mapper                   *storage.PathMapper
	registry                 *adapters.Registry
	svcMgr                   *services.Manager
	mtlsSrv                  *http.Server
	adminSrv                 *http.Server
	mtlsAddr                 string
	adminAddr                string
	stopCh                   chan struct{}
	stopOnce                 sync.Once
	bgCtx                    context.Context
	bgCancel                 context.CancelFunc
	bgDone                   chan struct{}
	startupRecoveryDone      chan struct{}
	recoveryWake             chan struct{}
	recoveryDone             chan struct{}
	startupCleanupDone       chan struct{}
	cleanupWake              chan struct{}
	cleanupDone              chan struct{}
	storeCloseOnce           sync.Once
	storeCloseErr            error
	storeClosedDone          chan struct{}
	localMu                  sync.Mutex
	localCancel              context.CancelFunc
	localDone                chan struct{}
	jobLocksMu               sync.Mutex
	jobLocks                 map[string]*jobLockEntry
	cleanupMu                sync.Mutex
	cleanupSweepHook         func(jobID string)
	beforeRecoveryJobHook    func(jobID string)
	beforeBeginPromotionHook func(leaseID int64)
	finalizePromotionHook    func(leaseID int64) error
}

// New initializes the local CA, verifies SQLite locality, opens SQLite, and constructs the coordinator server.
func New(cfg Config) (*Server, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("data_dir is required")
	}
	if cfg.MTLSListen == "" {
		cfg.MTLSListen = "127.0.0.1:8443"
	}
	if cfg.AdminListen == "" {
		cfg.AdminListen = "127.0.0.1:8080"
	}
	if cfg.RetentionDays < 14 || cfg.RetentionDays > 30 {
		cfg.RetentionDays = 14
	}
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = 2 * time.Second
	}
	if cfg.HealthCheckInterval <= 0 {
		cfg.HealthCheckInterval = 2 * time.Second
	}
	if cfg.StaleWorkerAfter <= 0 {
		cfg.StaleWorkerAfter = defaultStaleWorker
	}
	if cfg.ExecutionPolicy == "" {
		cfg.ExecutionPolicy = types.PolicyPreferRemote
	}
	if !types.ValidExecutionPolicy(cfg.ExecutionPolicy) {
		return nil, fmt.Errorf("invalid execution_policy %q (must be prefer_remote, prefer_local, or remote_only)", cfg.ExecutionPolicy)
	}
	if cfg.RemoteFallbackWait < 0 || (!cfg.RemoteFallbackSet && cfg.RemoteFallbackWait == 0) {
		cfg.RemoteFallbackWait = 15 * time.Second
	}
	if cfg.LocalWorkerCPUCap <= 0 || cfg.LocalWorkerCPUCap > 100 {
		cfg.LocalWorkerCPUCap = 50
	}
	if cfg.LocalWorkerMemoryMB <= 0 {
		cfg.LocalWorkerMemoryMB = 2048
	}
	if cfg.LocalWorkerMaxCPUPercent <= 0 || cfg.LocalWorkerMaxCPUPercent > 100 {
		cfg.LocalWorkerMaxCPUPercent = 90
	}

	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	dbPath := filepath.Join(cfg.DataDir, "columbina.db")

	// Safety rule: refuse SQLite on network filesystems unless explicitly overridden.
	if isNet, fsType, err := storage.IsNetworkFilesystem(dbPath); err == nil && isNet && !cfg.AllowNetworkSQLiteUnsafe {
		return nil, fmt.Errorf("refusing to open SQLite on network filesystem (%s) at %s; move --data-dir to a local disk", fsType, dbPath)
	}

	ca, err := pki.InitOrLoadCA(filepath.Join(cfg.DataDir, "pki"), cfg.ExtraSANs)
	if err != nil {
		return nil, err
	}
	st, err := store.Open(dbPath)
	if err != nil {
		return nil, err
	}
	srvTLS, err := pki.ServerTLSConfig(ca.CertPEM, ca.ServerCertPEM, ca.ServerKeyPEM)
	if err != nil {
		_ = st.Close()
		return nil, err
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:             cfg,
		ca:              ca,
		store:           st,
		mapper:          storage.NewPathMapper(cfg.SharedMounts),
		registry:        adapters.NewDefaultRegistry(),
		svcMgr:          services.NewManager(st),
		stopCh:          make(chan struct{}),
		recoveryWake:    make(chan struct{}, 1),
		cleanupWake:     make(chan struct{}, 1),
		storeClosedDone: make(chan struct{}),
		jobLocks:        make(map[string]*jobLockEntry),
		bgCtx:           bgCtx,
		bgCancel:        bgCancel,
	}
	s.mtlsSrv = &http.Server{
		Addr:      cfg.MTLSListen,
		Handler:   s.workerMux(),
		TLSConfig: srvTLS,
	}
	s.adminSrv = &http.Server{
		Addr:    cfg.AdminListen,
		Handler: s.adminMux(),
	}
	return s, nil
}

// MTLSAddr returns the bound mTLS listener address after Start.
func (s *Server) MTLSAddr() string { return s.mtlsAddr }

// AdminAddr returns the bound Admin/Dashboard listener address after Start.
func (s *Server) AdminAddr() string { return s.adminAddr }

// CAFingerprint returns the coordinator local CA SHA-256 fingerprint.
func (s *Server) CAFingerprint() string { return s.ca.Fingerprint }

// Store exposes the underlying SQLite store (for integration tests/maintenance).
func (s *Server) Store() *store.Store { return s.store }

func (s *Server) lockJobPromotion(jobID string) func() {
	s.jobLocksMu.Lock()
	ent, ok := s.jobLocks[jobID]
	if !ok {
		ent = &jobLockEntry{}
		s.jobLocks[jobID] = ent
	}
	ent.refs++
	s.jobLocksMu.Unlock()

	ent.mu.Lock()
	var once sync.Once
	return func() {
		once.Do(func() {
			ent.mu.Unlock()
			s.releaseJobLock(jobID, ent)
		})
	}
}

func (s *Server) releaseJobLock(jobID string, ent *jobLockEntry) {
	s.jobLocksMu.Lock()
	ent.refs--
	if ent.refs == 0 && s.jobLocks[jobID] == ent {
		delete(s.jobLocks, jobID)
	}
	s.jobLocksMu.Unlock()
}

func (s *Server) tryLockJobPromotion(jobID string) bool {
	s.jobLocksMu.Lock()
	ent, ok := s.jobLocks[jobID]
	if !ok {
		s.jobLocksMu.Unlock()
		return true
	}
	ent.refs++
	s.jobLocksMu.Unlock()

	locked := ent.mu.TryLock()
	if locked {
		ent.mu.Unlock()
	}
	s.releaseJobLock(jobID, ent)
	return locked
}

func (s *Server) closeStoreOnce() error {
	s.storeCloseOnce.Do(func() {
		s.storeCloseErr = s.store.Close()
		if s.storeClosedDone != nil {
			close(s.storeClosedDone)
		}
	})
	return s.storeCloseErr
}

// Start binds both listeners and starts background lease sweeper, recovery, cleanup, log pruner, and health checker.
func (s *Server) Start() error {
	mtlsLn, err := net.Listen("tcp", s.cfg.MTLSListen)
	if err != nil {
		return fmt.Errorf("listen mTLS %s: %w", s.cfg.MTLSListen, err)
	}
	s.mtlsAddr = mtlsLn.Addr().String()

	adminLn, err := net.Listen("tcp", s.cfg.AdminListen)
	if err != nil {
		_ = mtlsLn.Close()
		return fmt.Errorf("listen admin %s: %w", s.cfg.AdminListen, err)
	}
	s.adminAddr = adminLn.Addr().String()

	go func() {
		if err := s.mtlsSrv.ServeTLS(mtlsLn, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("mTLS server error: %v", err)
		}
	}()
	go func() {
		if err := s.adminSrv.Serve(adminLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("admin server error: %v", err)
		}
	}()

	s.startupRecoveryDone = make(chan struct{})
	s.recoveryDone = make(chan struct{})
	s.startupCleanupDone = make(chan struct{})
	s.cleanupDone = make(chan struct{})
	s.bgDone = make(chan struct{})
	go func() {
		defer close(s.bgDone)
		s.backgroundLoops()
	}()
	go func() {
		defer close(s.recoveryDone)
		s.recoveryLoop()
	}()
	go func() {
		defer close(s.cleanupDone)
		s.cleanupLoop()
	}()
	if err := s.startLocalWorker(); err != nil {
		log.Printf("local fallback worker start failed: %v", err)
	}
	return nil
}

// Shutdown gracefully stops the local fallback worker, HTTP servers, background loops, and closes SQLite.
// If ctx expires before background loops exit, Shutdown returns ctx.Err() and defers closing SQLite until they exit.
func (s *Server) Shutdown(ctx context.Context) error {
	s.stopLocalWorker()
	s.stopOnce.Do(func() {
		close(s.stopCh)
		if s.bgCancel != nil {
			s.bgCancel()
		}
	})
	err1 := s.mtlsSrv.Shutdown(ctx)
	err2 := s.adminSrv.Shutdown(ctx)

	var waitErr error
	timedOut := false
	for _, done := range []chan struct{}{s.bgDone, s.recoveryDone, s.cleanupDone} {
		if done == nil {
			continue
		}
		select {
		case <-done:
		case <-ctx.Done():
			timedOut = true
			if waitErr == nil {
				waitErr = ctx.Err()
			}
		}
	}
	if timedOut {
		bgDone := s.bgDone
		recDone := s.recoveryDone
		cleanDone := s.cleanupDone
		go func() {
			for _, done := range []chan struct{}{bgDone, recDone, cleanDone} {
				if done != nil {
					<-done
				}
			}
			_ = s.closeStoreOnce()
		}()
		return errors.Join(err1, err2, waitErr)
	}
	err3 := s.closeStoreOnce()
	return errors.Join(err1, err2, err3)
}

func (s *Server) triggerPromotionRecovery() {
	if s.recoveryWake == nil {
		return
	}
	select {
	case s.recoveryWake <- struct{}{}:
	default:
	}
}

func (s *Server) recoveryLoop() {
	s.reconcilePendingPromotionsOnly(s.bgCtx)
	if s.startupRecoveryDone != nil {
		close(s.startupRecoveryDone)
	}
	for {
		select {
		case <-s.stopCh:
			return
		case <-s.recoveryWake:
			s.reconcilePendingPromotionsOnly(s.bgCtx)
		}
	}
}

func (s *Server) triggerCompletedCleanup() {
	if s.cleanupWake == nil {
		return
	}
	select {
	case s.cleanupWake <- struct{}{}:
	default:
	}
}

func (s *Server) cleanupLoop() {
	s.reconcileCompletedCleanup(s.bgCtx)
	if s.startupCleanupDone != nil {
		close(s.startupCleanupDone)
	}
	for {
		select {
		case <-s.stopCh:
			return
		case <-s.cleanupWake:
			s.reconcileCompletedCleanup(s.bgCtx)
		}
	}
}

func (s *Server) backgroundLoops() {
	sweepTicker := time.NewTicker(s.cfg.SweepInterval)
	healthTicker := time.NewTicker(s.cfg.HealthCheckInterval)
	pruneTicker := time.NewTicker(6 * time.Hour)
	defer sweepTicker.Stop()
	defer healthTicker.Stop()
	defer pruneTicker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-sweepTicker.C:
			s.SweepOnce(time.Now().UTC())
		case <-healthTicker.C:
			ctx, cancel := context.WithTimeout(s.bgCtx, 3*time.Second)
			_ = s.svcMgr.CheckAll(ctx)
			cancel()
		case <-pruneTicker.C:
			_, _ = s.store.PruneOldLogs(s.cfg.RetentionDays, time.Now().UTC())
		}
	}
}

// SweepOnce triggers promotion recovery and completed-job cleanup asynchronously,
// expires stale leases, and cleans staging directories.
func (s *Server) SweepOnce(now time.Time) int {
	s.triggerPromotionRecovery()
	s.triggerCompletedCleanup()
	staleStaging, count, err := s.store.ExpireStaleLeases(now)
	if err != nil {
		log.Printf("lease sweep error: %v", err)
		return 0
	}
	s.cleanupStaleStaging(staleStaging)
	return count
}

func (s *Server) cleanupStaleStaging(relPaths []string) {
	for _, rel := range relPaths {
		if rel == "" {
			continue
		}
		cleanRel := filepath.Clean(filepath.FromSlash(rel))
		if filepath.IsAbs(cleanRel) || cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
			continue
		}
		relSlash := filepath.ToSlash(cleanRel)
		if err := storage.SafeRemoveAllWithinRoot(s.cfg.DataDir, relSlash); err != nil {
			log.Printf("stale staging cleanup skipped for %s under data dir: %v", relSlash, err)
		}
		for _, root := range s.mapper.AllRoots() {
			if err := storage.SafeRemoveAllWithinRoot(root, relSlash); err != nil {
				log.Printf("stale staging cleanup skipped for %s under %s: %v", relSlash, root, err)
			}
		}
	}
}

func (s *Server) workerMux() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/ca.crt", s.handleGetCA)
	mux.HandleFunc("POST /api/v1/pair", s.handlePair)

	// Protected mTLS worker routes — certificate validity & revocation checked on EVERY request.
	mux.Handle("POST /api/v1/worker/heartbeat", s.requireWorkerMTLS(s.handleWorkerHeartbeat))
	mux.Handle("POST /api/v1/worker/poll", s.requireWorkerMTLS(s.handleWorkerPoll))
	mux.Handle("POST /api/v1/worker/self-revoke", s.requireWorkerMTLS(s.handleWorkerSelfRevoke))
	mux.Handle("POST /api/v1/worker/leases/{id}/heartbeat", s.requireWorkerMTLS(s.handleLeaseHeartbeat))
	mux.Handle("POST /api/v1/worker/leases/{id}/artifacts", s.requireWorkerMTLS(s.handleLeaseArtifactUpload))
	mux.Handle("POST /api/v1/worker/leases/{id}/yield", s.requireWorkerMTLS(s.handleLeaseYield))
	mux.Handle("POST /api/v1/worker/leases/{id}/fail", s.requireWorkerMTLS(s.handleLeaseFail))
	mux.Handle("POST /api/v1/worker/leases/{id}/complete", s.requireWorkerMTLS(s.handleLeaseComplete))
	return mux
}

func (s *Server) adminMux() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/status", s.handleAdminStatus)
	mux.HandleFunc("POST /api/v1/pairing/tokens", s.handleCreatePairingToken)
	mux.HandleFunc("GET /api/v1/workers", s.handleListWorkers)
	mux.HandleFunc("POST /api/v1/workers/{id}/revoke", s.handleAdminRevokeWorker)
	mux.HandleFunc("POST /api/v1/jobs", s.handleSubmitJob)
	mux.HandleFunc("GET /api/v1/jobs", s.handleListJobs)
	mux.HandleFunc("GET /api/v1/jobs/{id}", s.handleGetJob)
	mux.HandleFunc("POST /api/v1/jobs/{id}/cancel", s.handleCancelJob)
	mux.HandleFunc("GET /api/v1/jobs/{id}/artifacts/{name...}", s.handleDownloadArtifact)
	mux.HandleFunc("GET /api/v1/services", s.handleListServices)
	mux.HandleFunc("/services/{name}/{rest...}", s.handleServiceProxy)
	mux.HandleFunc("/services/{name}", s.handleServiceProxy)
	mux.HandleFunc("GET /api/v1/audit", s.handleListAudit)
	mux.HandleFunc("POST /api/v1/admin/backup", s.handleAdminBackup)
	mux.HandleFunc("POST /api/v1/admin/prune", s.handleAdminPrune)
	mux.Handle("/", dashboard.Handler())
	return mux
}

type workerCtxKey struct{}

func (s *Server) requireWorkerMTLS(next func(http.ResponseWriter, *http.Request, *types.Worker)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "valid mTLS client certificate required"})
			return
		}
		leaf := r.TLS.VerifiedChains[0][0]
		serial := pki.FormatSerial(leaf.SerialNumber)
		worker, err := s.store.GetWorkerByCertSerial(serial)
		if errors.Is(err, store.ErrWorkerRevoked) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "worker certificate has been revoked"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unknown worker certificate"})
			return
		}
		ctx := context.WithValue(r.Context(), workerCtxKey{}, worker)
		next(w, r.WithContext(ctx), worker)
	})
}

func (s *Server) handleGetCA(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/x-pem-file")
	w.Header().Set("X-Columbina-CA-Fingerprint", s.ca.Fingerprint)
	_, _ = w.Write(s.ca.CertPEM)
}

func (s *Server) handlePair(w http.ResponseWriter, r *http.Request) {
	var req types.PairRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if strings.TrimSpace(req.Token) == "" || strings.TrimSpace(req.CSRPEM) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "token and csr_pem required"})
		return
	}
	now := time.Now().UTC()
	if err := s.store.ValidatePairingToken(req.Token, now); err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}
	workerID := newID("wrk")
	certPEM, serialHex, err := pki.SignWorkerCSR(s.ca.Cert, s.ca.Key, []byte(req.CSRPEM), workerID, 365*24*time.Hour)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid CSR: " + err.Error()})
		return
	}
	name := strings.TrimSpace(req.WorkerName)
	if name == "" {
		name = req.Hostname
	}
	worker := &types.Worker{
		ID:         workerID,
		Name:       name,
		Hostname:   req.Hostname,
		OS:         req.OS,
		Arch:       req.Arch,
		Status:     types.WorkerPaired,
		CertSerial: serialHex,
		CertPEM:    string(certPEM),
		Consent:    types.DefaultConsentConfig(),
	}
	if err := s.store.ConsumePairingTokenAndCreateWorker(req.Token, worker, now); err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, types.PairResponse{
		WorkerID:      workerID,
		CertSerial:    serialHex,
		ClientCertPEM: string(certPEM),
		CACertPEM:     string(s.ca.CertPEM),
		CAFingerprint: s.ca.Fingerprint,
	})
}

func (s *Server) handleWorkerHeartbeat(w http.ResponseWriter, r *http.Request, worker *types.Worker) {
	var req types.HeartbeatRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 2<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	now := time.Now().UTC()
	if err := s.store.UpdateWorkerHeartbeat(worker.ID, req, now); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrWorkerRevoked) {
			status = http.StatusUnauthorized
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, types.HeartbeatResponse{ServerTime: now, WorkerID: worker.ID, OK: true})
}

func (s *Server) routingConfig(loads map[string]scheduler.WorkerLoad) scheduler.RoutingConfig {
	return scheduler.RoutingConfig{
		DefaultPolicy:      s.cfg.ExecutionPolicy,
		DefaultFallbackSec: int(s.cfg.RemoteFallbackWait / time.Second),
		StaleWorkerAfter:   s.cfg.StaleWorkerAfter,
		WorkerLoads:        loads,
	}
}

func (s *Server) handleWorkerPoll(w http.ResponseWriter, _ *http.Request, worker *types.Worker) {
	now := time.Now().UTC()
	// Refresh latest persisted worker state before matching.
	fresh, err := s.store.GetWorker(worker.ID)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}
	allWorkers, err := s.store.ListWorkers()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	leaseLoads, err := s.store.ActiveLeaseLoads(now)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	loads := make(map[string]scheduler.WorkerLoad, len(leaseLoads))
	for id, load := range leaseLoads {
		loads[id] = scheduler.WorkerLoad{ActiveSlots: load.ActiveSlots, GPUActive: load.GPUActive}
	}
	for i := range allWorkers {
		load := loads[allWorkers[i].ID]
		allWorkers[i].ActiveSlots = load.ActiveSlots
		allWorkers[i].GPUActiveSlots = load.GPUActive
		allWorkers[i].MaxConcurrentJobs = allWorkers[i].Consent.EffectiveMaxConcurrentJobs()
		if load.ActiveSlots > 0 {
			allWorkers[i].Status = types.WorkerBusy
		}
	}
	freshLoad := loads[fresh.ID]
	fresh.ActiveSlots = freshLoad.ActiveSlots
	fresh.GPUActiveSlots = freshLoad.GPUActive
	routingCfg := s.routingConfig(loads)
	lease, job, err := s.store.ClaimNextLeaseWithCapacity(fresh.ID, func(candidate *types.Job) bool {
		ok, _ := scheduler.AllowDispatch(fresh, candidate, allWorkers, routingCfg, now)
		return ok
	}, now)
	if errors.Is(err, store.ErrWorkerRevoked) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if lease == nil {
		writeJSON(w, http.StatusOK, types.PollResponse{Assigned: false})
		return
	}
	writeJSON(w, http.StatusOK, types.PollResponse{Assigned: true, Job: job, Lease: lease})
}

func (s *Server) handleWorkerSelfRevoke(w http.ResponseWriter, r *http.Request, worker *types.Worker) {
	var body struct {
		Reason string `json:"reason"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	if body.Reason == "" {
		body.Reason = "worker_owner_self_revoke"
	}
	stale, err := s.store.RevokeWorker(worker.ID, worker.ID, body.Reason, time.Now().UTC())
	if errors.Is(err, store.ErrLocalWorkerProtected) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.cleanupStaleStaging(stale)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "revoked": true})
}

func (s *Server) handleLeaseHeartbeat(w http.ResponseWriter, r *http.Request, worker *types.Worker) {
	leaseID, err := parseLeaseID(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var req types.LeaseHeartbeatRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	exp, cancel, err := s.store.HeartbeatLease(leaseID, worker.ID, req.Checkpoint, req.Logs, time.Now().UTC())
	if errors.Is(err, store.ErrStaleLease) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, types.LeaseHeartbeatResponse{Active: !cancel, ExpiresAt: exp, Cancel: cancel})
}

func (s *Server) handleLeaseArtifactUpload(w http.ResponseWriter, r *http.Request, worker *types.Worker) {
	leaseID, err := parseLeaseID(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	lease, job, err := s.store.ValidateActiveLease(leaseID, worker.ID, time.Now().UTC())
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	relName := strings.TrimSpace(r.URL.Query().Get("name"))
	if relName == "" {
		relName = strings.TrimSpace(r.Header.Get("X-Columbina-Artifact-Name"))
	}
	cleanRel := filepath.Clean(filepath.FromSlash(relName))
	if relName == "" || filepath.IsAbs(cleanRel) || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid artifact name"})
		return
	}
	if storage.IsReservedPromotionPath(cleanRel) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "artifact name uses reserved Columbina promotion filename"})
		return
	}
	stagingDir := storage.StagingDir(s.cfg.DataDir, job.ID, lease.ID)
	destFile := filepath.Join(stagingDir, cleanRel)
	if err := os.MkdirAll(filepath.Dir(destFile), 0o755); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	limited := io.LimitReader(r.Body, maxSmallArtifactBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if len(data) > maxSmallArtifactBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "artifact exceeds coordinator small HTTP cap (50 MB); use shared storage (share://)"})
		return
	}
	if err := os.WriteFile(destFile, data, 0o644); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	digest, size, _ := storage.FileSHA256(destFile)
	writeJSON(w, http.StatusCreated, map[string]any{"ok": true, "rel_path": filepath.ToSlash(cleanRel), "size_bytes": size, "sha256": digest})
}

func (s *Server) handleLeaseYield(w http.ResponseWriter, r *http.Request, worker *types.Worker) {
	leaseID, err := parseLeaseID(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var req types.YieldRequest
	_ = json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&req)
	if err := s.store.YieldLease(leaseID, worker.ID, req.Reason, req.Checkpoint, req.Logs, time.Now().UTC()); err != nil {
		if errors.Is(err, store.ErrStaleLease) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleLeaseFail(w http.ResponseWriter, r *http.Request, worker *types.Worker) {
	leaseID, err := parseLeaseID(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var req types.FailRequest
	_ = json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&req)
	if err := s.store.FailLease(leaseID, worker.ID, req.Error, req.Retryable, req.Logs, time.Now().UTC()); err != nil {
		if errors.Is(err, store.ErrStaleLease) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func manifestsEqual(a, b *types.OutputManifest) bool {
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

func isSafePathSegment(seg string) bool {
	return seg != "" && seg != "." && seg != ".." && !strings.ContainsAny(seg, "/\\")
}

func (s *Server) cleanupJobCheckpoints(jobID string, manifest *types.OutputManifest) error {
	if manifest == nil || manifest.Kind != "shared_storage" || manifest.StagingLogical == "" {
		return nil
	}
	if !isSafePathSegment(jobID) {
		return fmt.Errorf("%w: invalid job id %q", storage.ErrPathTraversal, jobID)
	}
	mountName, _, _, err := s.mapper.Resolve(manifest.StagingLogical)
	if err != nil {
		return err
	}
	mountRoot, ok := s.mapper.MountRoot(mountName)
	if !ok || mountRoot == "" {
		return storage.ErrMountNotMapped
	}
	return storage.SafeRemoveAllWithinRoot(mountRoot, filepath.ToSlash(filepath.Join(".checkpoints", jobID)))
}

func (s *Server) cleanupStagingDir(jobID string, leaseID int64, manifest *types.OutputManifest) error {
	if !isSafePathSegment(jobID) || leaseID <= 0 {
		return fmt.Errorf("%w: invalid job/lease staging identifier (%q, %d)", storage.ErrPathTraversal, jobID, leaseID)
	}
	wantRel := storage.StagingRelPath(jobID, leaseID)
	if manifest != nil && manifest.Kind == "shared_storage" && manifest.StagingLogical != "" {
		mountName, _, relPath, err := s.mapper.Resolve(manifest.StagingLogical)
		if err != nil {
			return err
		}
		if filepath.ToSlash(filepath.Clean(relPath)) != wantRel {
			return fmt.Errorf("%w: unexpected staging path %q", storage.ErrPathTraversal, manifest.StagingLogical)
		}
		mountRoot, ok := s.mapper.MountRoot(mountName)
		if !ok || mountRoot == "" {
			return storage.ErrMountNotMapped
		}
		return storage.SafeRemoveAllWithinRoot(mountRoot, wantRel)
	}
	return storage.SafeRemoveAllWithinRoot(s.cfg.DataDir, wantRel)
}

func (s *Server) cleanupCompletedJobArtifactsLocked(jobID string, leaseID int64, destDir string, manifest *types.OutputManifest) error {
	if s.cleanupSweepHook != nil {
		s.cleanupSweepHook(jobID)
	}
	if jobID == "" || leaseID <= 0 {
		return nil
	}
	var errs []error
	if err := s.cleanupStagingDir(jobID, leaseID, manifest); err != nil {
		errs = append(errs, fmt.Errorf("staging cleanup: %w", err))
	}
	if destDir != "" {
		if err := storage.CleanupCommittedPromotion(destDir, leaseID, manifest); err != nil {
			errs = append(errs, fmt.Errorf("promotion cleanup: %w", err))
		}
	}
	if err := s.cleanupJobCheckpoints(jobID, manifest); err != nil {
		errs = append(errs, fmt.Errorf("checkpoint cleanup: %w", err))
	}
	return errors.Join(errs...)
}

func (s *Server) cleanupCompletedJobAndMark(jobID string, leaseID int64, destDir string, manifest *types.OutputManifest) error {
	s.cleanupMu.Lock()
	err := s.cleanupCompletedJobArtifactsLocked(jobID, leaseID, destDir, manifest)
	s.cleanupMu.Unlock()
	if err != nil {
		log.Printf("completed-job cleanup incomplete for job=%s lease=%d: %v", jobID, leaseID, err)
		return err
	}
	if mErr := s.store.MarkJobCleanupDone(jobID); mErr != nil {
		log.Printf("mark cleanup done failed for job=%s: %v", jobID, mErr)
		return mErr
	}
	return nil
}

func (s *Server) reconcileCompletedCleanup(ctx context.Context) {
	if ctx != nil && ctx.Err() != nil {
		return
	}
	pending, err := s.store.ListJobsPendingCleanup()
	if err != nil {
		log.Printf("list jobs pending cleanup error: %v", err)
		return
	}
	for i := range pending {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		j := &pending[i]
		var leaseID int64
		if j.ActiveLeaseID != nil && *j.ActiveLeaseID > 0 {
			leaseID = *j.ActiveLeaseID
		} else if j.OutputManifest != nil && j.OutputManifest.LeaseID > 0 {
			leaseID = j.OutputManifest.LeaseID
		}
		if leaseID <= 0 {
			_ = s.store.MarkJobCleanupDone(j.ID)
			continue
		}
		_ = s.cleanupCompletedJobAndMark(j.ID, leaseID, j.PromotedPath, j.OutputManifest)
	}
}

func (s *Server) finalizePromotion(leaseID int64, workerID string, manifest *types.OutputManifest, destDir string, now time.Time) error {
	if s.finalizePromotionHook != nil {
		if err := s.finalizePromotionHook(leaseID); err != nil {
			return err
		}
	}
	return s.store.FinalizePromotion(leaseID, workerID, manifest, destDir, now)
}

func (s *Server) handleLeaseComplete(w http.ResponseWriter, r *http.Request, worker *types.Worker) {
	leaseID, err := parseLeaseID(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var req types.CompleteRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}

	// Pre-check to resolve job ID for per-job promotion locking (also handles already-completed fast path).
	_, jobHint, err := s.store.ValidateLeaseForCompletion(leaseID, worker.ID, time.Now().UTC())
	if errors.Is(err, store.ErrAlreadyCompleted) {
		promoted := ""
		if jobHint != nil {
			promoted = jobHint.PromotedPath
		}
		s.triggerCompletedCleanup()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "promoted_path": promoted})
		return
	}
	if err != nil || jobHint == nil {
		msg := "stale lease"
		if err != nil {
			msg = err.Error()
		}
		writeJSON(w, http.StatusConflict, map[string]string{"error": msg})
		return
	}

	unlockPromote := s.lockJobPromotion(jobHint.ID)
	defer unlockPromote()

	// Allow completion retries for active, promoting, and already-completed leases owned by worker.
	lease, job, err := s.store.ValidateLeaseForCompletion(leaseID, worker.ID, time.Now().UTC())
	if errors.Is(err, store.ErrAlreadyCompleted) {
		promoted := ""
		if job != nil {
			promoted = job.PromotedPath
		}
		unlockPromote()
		s.triggerCompletedCleanup()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "promoted_path": promoted})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}

	manifest := req.Manifest
	if lease.State == types.LeasePromoting {
		if job.OutputManifest != nil {
			if req.Manifest != nil && !manifestsEqual(req.Manifest, job.OutputManifest) {
				writeJSON(w, http.StatusConflict, map[string]string{"error": "manifest does not match in-progress promotion"})
				return
			}
			manifest = job.OutputManifest
		} else if req.Manifest != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "manifest does not match in-progress promotion"})
			return
		}
	}
	if manifest == nil {
		if err := s.store.CompleteLease(leaseID, worker.ID, nil, "", req.Logs, time.Time{}); err != nil {
			if errors.Is(err, store.ErrStaleLease) {
				writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "promoted_path": ""})
		return
	}

	var stagingLocal string
	var destDir string
	if manifest.Kind == "shared_storage" && manifest.StagingLogical != "" && manifest.DestinationDir != "" {
		_, resolved, _, err := s.mapper.Resolve(manifest.StagingLogical)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "resolve staging logical path: " + err.Error()})
			return
		}
		// Guard against stale/mismatched fencing dir name.
		wantSuffix := filepath.Join(".staging", fmt.Sprintf("%s_%d", job.ID, lease.ID))
		if !strings.HasSuffix(filepath.Clean(resolved), wantSuffix) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "staging path does not match active lease fencing token"})
			return
		}
		stagingLocal = resolved
		destDir = manifest.DestinationDir
	} else {
		stagingLocal = storage.StagingDir(s.cfg.DataDir, job.ID, lease.ID)
		destDir = filepath.Join(s.cfg.DataDir, "artifacts", job.ID)
	}
	if lease.State == types.LeasePromoting && job.PromotedPath != "" {
		destDir = job.PromotedPath
	}

	// Pre-flight checks before entering DB promoting state.
	if err := storage.CheckDestinationPromotable(destDir, job.ID, lease.ID); err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, storage.ErrAlreadyPromoted) {
			code = http.StatusConflict
		}
		writeJSON(w, code, map[string]string{"error": "atomic promotion failed: " + err.Error()})
		return
	}
	mJob, mLease, hasMarker := storage.ReadPromotionMarker(destDir)
	alreadyPromotedThisLease := hasMarker && mJob == job.ID && mLease == lease.ID
	if !alreadyPromotedThisLease {
		if err := storage.VerifyManifest(stagingLocal, manifest); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "atomic promotion failed: " + err.Error()})
			return
		}
	}

	if s.beforeBeginPromotionHook != nil {
		s.beforeBeginPromotionHook(leaseID)
	}

	// Phase 1: commit JobPromoting/LeasePromoting BEFORE touching destDir; zero time samples expiry inside tx.
	if _, err := s.store.BeginPromotion(leaseID, worker.ID, manifest, destDir, req.Logs, time.Time{}); err != nil {
		if errors.Is(err, store.ErrAlreadyCompleted) {
			unlockPromote()
			s.triggerCompletedCleanup()
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "promoted_path": destDir})
			return
		}
		if errors.Is(err, store.ErrStaleLease) || errors.Is(err, store.ErrInvalidOperation) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	// Phase 2: crash-safe, idempotent promotion (keeps stagingDir until DB finalizes).
	if err := storage.PromoteRecoverable(stagingLocal, destDir, manifest); err != nil {
		if mJob2, mLease2, ok2 := storage.ReadPromotionMarker(destDir); !ok2 || mJob2 != job.ID || mLease2 != lease.ID {
			if rbErr := storage.RestoreAbortedPromotion(destDir, lease.ID, manifest); rbErr != nil {
				log.Printf("abort rollback incomplete for job=%s lease=%d; keeping JobPromoting for recovery: %v", job.ID, lease.ID, rbErr)
			} else {
				_ = s.store.AbortPromotion(leaseID, "coordinator", "atomic promotion failed: "+err.Error(), true, time.Now().UTC())
			}
		}
		code := http.StatusBadRequest
		if errors.Is(err, storage.ErrAlreadyPromoted) {
			code = http.StatusConflict
		}
		writeJSON(w, code, map[string]string{"error": "atomic promotion failed: " + err.Error()})
		return
	}

	// Phase 3: finalize DB completion (which sets cleanup_pending=1), release promoteMu, then clean artifacts.
	if err := s.finalizePromotion(leaseID, worker.ID, manifest, destDir, time.Now().UTC()); err != nil {
		if errors.Is(err, store.ErrStaleLease) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	unlockPromote()
	s.triggerCompletedCleanup()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "promoted_path": destDir})
}

func (s *Server) reconcilePendingPromotionsOnly(ctx context.Context) {
	if ctx != nil && ctx.Err() != nil {
		return
	}
	pending, err := s.store.ListPendingPromotions()
	if err != nil {
		log.Printf("list pending promotions error: %v", err)
		return
	}
	didFinalize := false
	for _, p := range pending {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		unlock := s.lockJobPromotion(p.JobID)
		if s.beforeRecoveryJobHook != nil {
			s.beforeRecoveryJobHook(p.JobID)
		}
		stagingLocal := storage.StagingDir(s.cfg.DataDir, p.JobID, p.LeaseID)
		if p.Manifest != nil && p.Manifest.Kind == "shared_storage" && p.Manifest.StagingLogical != "" {
			if _, resolved, _, rErr := s.mapper.Resolve(p.Manifest.StagingLogical); rErr == nil {
				stagingLocal = resolved
			}
		}
		now := time.Now().UTC()
		if mJob, mLease, ok := storage.ReadPromotionMarker(p.PromotedPath); ok && mJob == p.JobID && mLease == p.LeaseID {
			if err := s.finalizePromotion(p.LeaseID, p.WorkerID, p.Manifest, p.PromotedPath, now); err != nil {
				log.Printf("recovery finalize promotion failed for job=%s lease=%d: %v", p.JobID, p.LeaseID, err)
				unlock()
				continue
			}
			didFinalize = true
			log.Printf("recovery finalized promoted job=%s lease=%d", p.JobID, p.LeaseID)
			unlock()
			continue
		}
		if p.Manifest != nil && storage.VerifyManifest(stagingLocal, p.Manifest) == nil {
			if err := storage.PromoteRecoverable(stagingLocal, p.PromotedPath, p.Manifest); err == nil {
				// Output is now published; NEVER fall through to AbortPromotion if DB finalization fails.
				if fErr := s.finalizePromotion(p.LeaseID, p.WorkerID, p.Manifest, p.PromotedPath, now); fErr != nil {
					log.Printf("recovery finalize after promotion failed for job=%s lease=%d: %v", p.JobID, p.LeaseID, fErr)
					unlock()
					continue
				}
				didFinalize = true
				log.Printf("recovery promoted and finalized job=%s lease=%d", p.JobID, p.LeaseID)
				unlock()
				continue
			}
			if mJob, mLease, ok := storage.ReadPromotionMarker(p.PromotedPath); ok && mJob == p.JobID && mLease == p.LeaseID {
				log.Printf("recovery marker present after promote error for job=%s lease=%d; keeping JobPromoting", p.JobID, p.LeaseID)
				unlock()
				continue
			}
		}
		if rbErr := storage.RestoreAbortedPromotion(p.PromotedPath, p.LeaseID, p.Manifest); rbErr != nil {
			log.Printf("recovery rollback incomplete for job=%s lease=%d; keeping JobPromoting: %v", p.JobID, p.LeaseID, rbErr)
			unlock()
			continue
		}
		if err := s.store.AbortPromotion(p.LeaseID, "coordinator_recovery", "incomplete promotion aborted during startup recovery", true, now); err != nil {
			log.Printf("recovery abort promotion failed for job=%s lease=%d: %v", p.JobID, p.LeaseID, err)
		}
		unlock()
	}

	if didFinalize {
		s.triggerCompletedCleanup()
	}
}

func (s *Server) reconcilePendingPromotions() {
	s.reconcilePendingPromotionsOnly(s.bgCtx)
	// Run completed-job cleanup outside job promotion locks using O(dirty) cleanup_pending rows.
	s.reconcileCompletedCleanup(s.bgCtx)
}

func (s *Server) handleAdminStatus(w http.ResponseWriter, _ *http.Request) {
	workers, err := s.store.ListWorkers()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	rollups, err := s.store.QueueFamilyRollups()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	views, _ := s.svcMgr.ListViews()
	st := types.ClusterStatus{
		Project:            "Columbina",
		ServerTime:         time.Now().UTC(),
		CAFingerprint:      s.ca.Fingerprint,
		WorkersTotal:       len(workers),
		FamilyQueueRollups: rollups,
		RetentionDays:      s.cfg.RetentionDays,
		ExecutionPolicy:    s.cfg.ExecutionPolicy,
		RemoteFallbackSec:  int(s.cfg.RemoteFallbackWait / time.Second),
		LocalWorkerEnabled: s.cfg.LocalWorkerEnabled && s.cfg.ExecutionPolicy != types.PolicyRemoteOnly,
	}
	for _, wr := range workers {
		if wr.Status == types.WorkerRevoked || wr.RevokedAt != nil {
			st.WorkersRevoked++
			continue
		}
		st.WorkerSlotsTotal += wr.Consent.EffectiveMaxConcurrentJobs()
		st.WorkerSlotsUsed += wr.ActiveSlots
		switch {
		case wr.Status == types.WorkerPaused:
			st.WorkersPaused++
		case wr.ActiveSlots > 0:
			st.WorkersBusy++
		case wr.Status == types.WorkerIdle:
			st.WorkersIdle++
		}
	}
	for _, rollup := range rollups {
		st.JobsQueued += rollup.Waiting
		st.JobsRunning += rollup.Running + rollup.Publishing
		st.JobsCompleted += rollup.Completed
		st.JobsFailed += rollup.Failed
	}
	for _, v := range views {
		if v.SingleReplicaWarning {
			st.SingleReplicaWarnings = append(st.SingleReplicaWarnings, v)
		}
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleCreatePairingToken(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Label      string `json:"label"`
		TTLMinutes int    `json:"ttl_minutes"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	if body.Label == "" {
		body.Label = "worker"
	}
	if body.TTLMinutes <= 0 || body.TTLMinutes > 60 {
		body.TTLMinutes = 10
	}
	info, err := s.store.CreatePairingToken(body.Label, time.Duration(body.TTLMinutes)*time.Minute, time.Now().UTC())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, info)
}

func (s *Server) handleListWorkers(w http.ResponseWriter, _ *http.Request) {
	workers, err := s.store.ListWorkers()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": workers})
}

func (s *Server) handleAdminRevokeWorker(w http.ResponseWriter, r *http.Request) {
	workerID := r.PathValue("id")
	var body struct {
		Reason string `json:"reason"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	if body.Reason == "" {
		body.Reason = "operator_revoke"
	}
	stale, err := s.store.RevokeWorker(workerID, "admin", body.Reason, time.Now().UTC())
	if errors.Is(err, store.ErrLocalWorkerProtected) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "worker not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.cleanupStaleStaging(stale)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "worker_id": workerID, "revoked": true})
}

func (s *Server) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	var req types.SubmitJobRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if !types.ValidFamily(req.Family) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid workload family"})
		return
	}
	adapterName := req.Adapter
	if adapterName == "" {
		adapterName = string(req.Family)
	}
	ad, ok := s.registry.Get(adapterName)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown adapter: " + adapterName})
		return
	}
	defReq, err := ad.DefaultRequirements(req.Spec)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Requirements != nil {
		if req.Requirements.ExecutionPolicy != "" && !types.ValidExecutionPolicy(req.Requirements.ExecutionPolicy) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid execution_policy (must be prefer_remote, prefer_local, or remote_only)"})
			return
		}
		if req.Requirements.RemoteFallbackSec < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "remote_fallback_sec must be >= 0"})
			return
		}
		defReq = mergeRequirements(defReq, *req.Requirements)
	}
	if defReq.ExecutionPolicy == "" {
		defReq.ExecutionPolicy = s.cfg.ExecutionPolicy
	}
	if !types.ValidExecutionPolicy(defReq.ExecutionPolicy) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid execution_policy"})
		return
	}
	rp := ad.RetryPolicy()
	if req.RetryPolicy != nil {
		rp = *req.RetryPolicy
	}
	jobName := strings.TrimSpace(req.Name)
	if jobName == "" {
		jobName = string(req.Family) + "-job"
	}
	job := &types.Job{
		ID:           newID("job"),
		Family:       req.Family,
		Adapter:      adapterName,
		Name:         jobName,
		Status:       types.JobQueued,
		Spec:         req.Spec,
		Requirements: defReq,
		RetryPolicy:  rp,
	}
	if err := s.store.CreateJob(job, time.Now().UTC()); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, job)
}

func (s *Server) handleListJobs(w http.ResponseWriter, _ *http.Request) {
	jobs, err := s.store.ListJobs(200)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	detail, err := s.store.GetJobDetail(r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	if err := s.store.CancelJob(r.PathValue("id"), "admin", time.Now().UTC()); err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSON(w, code, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleDownloadArtifact(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	name := filepath.Clean(filepath.FromSlash(r.PathValue("name")))
	if filepath.IsAbs(name) || strings.HasPrefix(name, "..") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid artifact path"})
		return
	}
	baseDir := filepath.Join(s.cfg.DataDir, "artifacts", jobID)
	full := filepath.Join(baseDir, name)
	rel, err := filepath.Rel(baseDir, full)
	if err != nil || strings.HasPrefix(rel, "..") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "artifact traversal denied"})
		return
	}
	http.ServeFile(w, r, full)
}

func (s *Server) handleListServices(w http.ResponseWriter, _ *http.Request) {
	views, err := s.svcMgr.ListViews()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"services": views})
}

func (s *Server) handleServiceProxy(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	s.svcMgr.ServeProxy(w, r, name, "/services/"+name)
}

func (s *Server) handleListAudit(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if lStr := r.URL.Query().Get("limit"); lStr != "" {
		if n, err := strconv.Atoi(lStr); err == nil && n > 0 && n <= 1000 {
			limit = n
		}
	}
	events, err := s.store.ListAudit(limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) handleAdminBackup(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Dest string `json:"dest"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	dest := body.Dest
	if dest == "" {
		dest = filepath.Join(s.cfg.DataDir, "backups", fmt.Sprintf("columbina-%s.db", time.Now().UTC().Format("20060102T150405Z")))
	}
	if err := s.store.BackupTo(dest); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit("admin", "db.backup", "sqlite", dest, nil, time.Now().UTC())
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "path": dest})
}

func (s *Server) handleAdminPrune(w http.ResponseWriter, _ *http.Request) {
	deleted, err := s.store.PruneOldLogs(s.cfg.RetentionDays, time.Now().UTC())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "deleted": deleted, "retention_days": s.cfg.RetentionDays})
}

func parseLeaseID(r *http.Request) (int64, error) {
	raw := r.PathValue("id")
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("invalid lease id: %q", raw)
	}
	return id, nil
}

func mergeRequirements(base, override types.JobRequirements) types.JobRequirements {
	if override.OS != "" {
		base.OS = override.OS
	}
	if override.Arch != "" {
		base.Arch = override.Arch
	}
	if override.MinCPUCores > 0 {
		base.MinCPUCores = override.MinCPUCores
	}
	if override.MinRAMMB > 0 {
		base.MinRAMMB = override.MinRAMMB
	}
	if override.MinFreeDiskMB > 0 {
		base.MinFreeDiskMB = override.MinFreeDiskMB
	}
	if override.RequireGPU {
		base.RequireGPU = true
	}
	if override.MinVRAMMB > 0 {
		base.MinVRAMMB = override.MinVRAMMB
	}
	if len(override.RequiredRuntimes) > 0 {
		base.RequiredRuntimes = override.RequiredRuntimes
	}
	if len(override.RequiredCodecs) > 0 {
		base.RequiredCodecs = override.RequiredCodecs
	}
	if len(override.RequiredMounts) > 0 {
		base.RequiredMounts = override.RequiredMounts
	}
	if len(override.RequiredModels) > 0 {
		base.RequiredModels = override.RequiredModels
	}
	if override.SandboxProfile != "" {
		base.SandboxProfile = override.SandboxProfile
	}
	if override.ExecutionPolicy != "" {
		base.ExecutionPolicy = override.ExecutionPolicy
	}
	if override.RemoteFallbackSec > 0 {
		base.RemoteFallbackSec = override.RemoteFallbackSec
	}
	return base
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func newID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}
