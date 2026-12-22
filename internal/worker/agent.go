package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"columbina/internal/adapters"
	"columbina/internal/cache"
	"columbina/internal/idle"
	"columbina/internal/localipc"
	"columbina/internal/pki"
	"columbina/internal/procgroup"
	"columbina/internal/scheduler"
	"columbina/internal/services"
	"columbina/internal/storage"
	"columbina/internal/types"
)

// ErrRevoked signals that this worker's mTLS identity has been revoked by the coordinator or owner.
var ErrRevoked = errors.New("worker certificate revoked")

// Pair performs one-time token pairing with the coordinator, stores the CA cert and issued mTLS
// client certificate/key on disk, and writes worker.json.
func Pair(ctx context.Context, coordinatorURL, token, expectedCAFingerprint, dataDir string, baseCfg Config) (Config, error) {
	coordinatorURL = strings.TrimRight(strings.TrimSpace(coordinatorURL), "/")
	if coordinatorURL == "" || strings.TrimSpace(token) == "" {
		return Config{}, errors.New("coordinator URL and pairing token are required")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return Config{}, err
	}

	// Fetch coordinator CA cert first; never transmit pairing token or CSR until
	// the CA fingerprint is verified and the server cert chains to that pinned CA.
	bootTLS, err := pki.BootstrapTLSConfig(nil, "")
	if err != nil {
		return Config{}, err
	}
	bootClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: bootTLS},
	}

	// 1. Fetch coordinator CA certificate.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, coordinatorURL+"/api/v1/ca.crt", nil)
	if err != nil {
		return Config{}, err
	}
	caResp, err := bootClient.Do(req)
	if err != nil {
		return Config{}, fmt.Errorf("fetch coordinator CA: %w", err)
	}
	caPEM, err := io.ReadAll(io.LimitReader(caResp.Body, 1<<20))
	caResp.Body.Close()
	if err != nil || caResp.StatusCode != http.StatusOK {
		return Config{}, fmt.Errorf("fetch CA failed: status=%d err=%v", caResp.StatusCode, err)
	}
	actualFP, err := pki.CAFingerprint(caPEM)
	if err != nil {
		return Config{}, fmt.Errorf("invalid CA cert from coordinator: %w", err)
	}
	if expectedCAFingerprint != "" && pki.NormalizeFingerprint(actualFP) != pki.NormalizeFingerprint(expectedCAFingerprint) {
		return Config{}, fmt.Errorf("CA fingerprint mismatch: got %s want %s", actualFP, expectedCAFingerprint)
	}

	// Re-create client pinned strictly to the retrieved CA cert.
	pinnedTLS, err := pki.BootstrapTLSConfig(caPEM, "")
	if err != nil {
		return Config{}, err
	}
	pinnedClient := &http.Client{
		Timeout:   15 * time.Second,
		Transport: &http.Transport{TLSClientConfig: pinnedTLS},
	}

	hn, _ := os.Hostname()
	name := baseCfg.WorkerName
	if name == "" {
		name = hn
	}
	csrPEM, keyPEM, err := pki.GenerateWorkerCSR(name)
	if err != nil {
		return Config{}, err
	}

	body, _ := json.Marshal(types.PairRequest{
		Token:      token,
		WorkerName: name,
		Hostname:   hn,
		OS:         runtime.GOOS,
		Arch:       runtime.GOARCH,
		CSRPEM:     string(csrPEM),
	})
	pairReq, err := http.NewRequestWithContext(ctx, http.MethodPost, coordinatorURL+"/api/v1/pair", bytes.NewReader(body))
	if err != nil {
		return Config{}, err
	}
	pairReq.Header.Set("Content-Type", "application/json")
	pairResp, err := pinnedClient.Do(pairReq)
	if err != nil {
		return Config{}, fmt.Errorf("pair request failed: %w", err)
	}
	defer pairResp.Body.Close()
	respData, _ := io.ReadAll(io.LimitReader(pairResp.Body, 1<<20))
	if pairResp.StatusCode != http.StatusCreated && pairResp.StatusCode != http.StatusOK {
		return Config{}, fmt.Errorf("pair rejected (%d): %s", pairResp.StatusCode, strings.TrimSpace(string(respData)))
	}
	var pr types.PairResponse
	if err := json.Unmarshal(respData, &pr); err != nil {
		return Config{}, fmt.Errorf("parse pair response: %w", err)
	}

	caPath := filepath.Join(dataDir, "ca.crt")
	certPath := filepath.Join(dataDir, "worker.crt")
	keyPath := filepath.Join(dataDir, "worker.key")
	if err := os.WriteFile(caPath, caPEM, 0o644); err != nil {
		return Config{}, err
	}
	if err := os.WriteFile(certPath, []byte(pr.ClientCertPEM), 0o644); err != nil {
		return Config{}, err
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		return Config{}, err
	}

	cfg := baseCfg
	if cfg.WorkerName == "" {
		cfg.WorkerName = name
	}
	cfg.WorkerID = pr.WorkerID
	cfg.CoordinatorURL = coordinatorURL
	cfg.CertSerial = pr.CertSerial
	cfg.CACertPath = caPath
	cfg.ClientCertPath = certPath
	cfg.ClientKeyPath = keyPath
	if cfg.IPCAddr == "" {
		cfg.IPCAddr = localipc.DefaultAddress(dataDir)
	}
	if cfg.Consent.GPUPolicy == "" {
		cfg.Consent = types.DefaultConsentConfig()
	}
	if cfg.StorageMounts == nil {
		cfg.StorageMounts = map[string]string{}
	}
	if cfg.ServicePorts == nil {
		cfg.ServicePorts = map[string]int{}
	}
	if cfg.Consent.ServicesEnabled == nil {
		cfg.Consent.ServicesEnabled = map[string]bool{}
	}
	if cfg.HeartbeatIntervalSec <= 0 {
		cfg.HeartbeatIntervalSec = 3
	}
	if cfg.PollIntervalMS <= 0 {
		cfg.PollIntervalMS = 500
	}
	if err := SaveConfig(dataDir, cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Agent runs the opt-in worker lifecycle: local IPC control, idle sensing, optional live services,
// mTLS heartbeats, fail-closed job polling, cooperative yield, and hard process-group preemption.
type activeSlot struct {
	jobID      string
	yield      chan struct{}
	finalizing bool
}

type Agent struct {
	dataDir                string
	cfgMu                  sync.RWMutex
	cfg                    Config
	client                 *http.Client
	detector               idle.Detector
	mapper                 *storage.PathMapper
	modelCache             *cache.LRUCache
	registry               *adapters.Registry
	procRunner             procgroup.Runner
	ipcSrv                 localipc.Server
	svcMu                  sync.Mutex
	svcWG                  sync.WaitGroup
	shuttingDown           atomic.Bool
	svcHosts               map[string]*services.WorkerServiceHost
	activeMu               sync.Mutex
	activeJobID            string
	activeYield            chan struct{}
	activeSlots            map[int64]*activeSlot
	activeFinalizing       bool
	yieldReason            string
	revoked                bool
	cancelFn               context.CancelFunc
	jobWG                  sync.WaitGroup
	completeRetryDelays    []time.Duration
	completeRetryTimeout   time.Duration
	completeAttemptTimeout time.Duration
	beforeCompleteHook     func()
	beforeDrainHook        func()
	beforeWatcherDrainHook func()
}

// SetCompleteRetryPolicy overrides the transient /complete retry backoff delays and overall
// retry deadline for this Agent. Must be called before Run.
func (a *Agent) SetCompleteRetryPolicy(delays []time.Duration, timeout time.Duration) {
	a.cfgMu.Lock()
	defer a.cfgMu.Unlock()
	if len(delays) > 0 {
		a.completeRetryDelays = append([]time.Duration(nil), delays...)
	} else {
		a.completeRetryDelays = nil
	}
	a.completeRetryTimeout = timeout
}

// NewAgent constructs a worker Agent from a paired dataDir and Config.
func NewAgent(dataDir string, cfg Config) (*Agent, error) {
	caPEM, err := os.ReadFile(cfg.CACertPath)
	if err != nil {
		return nil, fmt.Errorf("read CA cert: %w", err)
	}
	certPEM, err := os.ReadFile(cfg.ClientCertPath)
	if err != nil {
		return nil, fmt.Errorf("read worker cert: %w", err)
	}
	keyPEM, err := os.ReadFile(cfg.ClientKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read worker key: %w", err)
	}
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	quotaBytes := int64(cfg.Consent.DiskCacheQuotaMB) * 1024 * 1024
	if quotaBytes <= 0 {
		quotaBytes = 1024 * 1024 * 1024
	}
	lru, err := cache.NewLRUCache(filepath.Join(dataDir, "model-cache"), quotaBytes)
	if err != nil {
		return nil, err
	}
	if cfg.IPCAddr == "" {
		cfg.IPCAddr = localipc.DefaultAddress(dataDir)
	}
	det := idle.NewDetector(idle.Options{
		ThresholdSec:         cfg.Consent.IdleThresholdSec,
		AssumeIdle:           cfg.AssumeIdle,
		RequireTrayTelemetry: cfg.RequireTrayTelemetry,
		QuietHours:           cfg.Consent.QuietHours,
	})
	svcHosts := make(map[string]*services.WorkerServiceHost)
	drainWin := time.Duration(cfg.Consent.GracePeriodSec) * time.Second
	if drainWin <= 0 {
		drainWin = 5 * time.Second
	}
	for name, enabled := range cfg.Consent.ServicesEnabled {
		if !enabled {
			continue
		}
		port := cfg.ServicePorts[name]
		svcHosts[name] = services.NewWorkerServiceHost(cfg.WorkerID, name, port, drainWin, true)
	}
	return &Agent{
		dataDir:    dataDir,
		cfg:        cfg,
		client:     &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}},
		detector:   det,
		mapper:     storage.NewPathMapper(cfg.StorageMounts),
		modelCache: lru,
		registry:   adapters.NewDefaultRegistry(),
		procRunner: procgroup.NewRunner(),
		svcHosts:   svcHosts,
	}, nil
}

// IPCAddr returns the worker's local IPC socket or named pipe address.
func (a *Agent) IPCAddr() string {
	a.cfgMu.RLock()
	defer a.cfgMu.RUnlock()
	return a.cfg.IPCAddr
}

func (a *Agent) cancelAgent() {
	a.activeMu.Lock()
	fn := a.cancelFn
	a.activeMu.Unlock()
	if fn != nil {
		fn()
	}
}

// Run starts local IPC, optional enabled services, idle watcher, heartbeat loop, and job poll loop.
func (a *Agent) Run(ctx context.Context) error {
	a.shuttingDown.Store(false)
	ctx, cancel := context.WithCancel(ctx)
	a.activeMu.Lock()
	a.cancelFn = cancel
	a.activeMu.Unlock()
	defer cancel()

	ipcSrv, err := localipc.Listen(a.IPCAddr())
	if err != nil {
		return fmt.Errorf("start local IPC at %s: %w", a.IPCAddr(), err)
	}
	a.ipcSrv = ipcSrv
	ipcDone := make(chan struct{})
	go func() {
		defer close(ipcDone)
		if err := ipcSrv.Serve(ctx, a.handleIPC); err != nil {
			log.Printf("worker IPC error: %v", err)
		}
	}()

	var wg sync.WaitGroup
	// Strict shutdown order on any exit: mark shuttingDown, cancel ctx, close IPC & wait for all
	// accepted IPC handlers to exit, preempt active job, drain services, wait loops, then wait svcWG.
	defer func() {
		a.shuttingDown.Store(true)
		cancel()
		_ = ipcSrv.Close()
		<-ipcDone
		a.triggerPreemption("worker_shutdown")
		a.drainAllServices()
		wg.Wait()
		a.triggerPreemption("worker_shutdown")
		a.jobWG.Wait()
		a.svcWG.Wait()
	}()

	// Start explicitly owner-enabled services (disabled by default!).
	a.startEnabledServicesIfIdle(ctx)

	// Immediately send initial heartbeat so coordinator sees live capabilities right away.
	if err := a.sendHeartbeat(ctx); errors.Is(err, ErrRevoked) {
		return ErrRevoked
	}
	if ctx.Err() != nil {
		return nil
	}

	wg.Add(3)
	go func() { defer wg.Done(); a.idleWatcherLoop(ctx) }()
	go func() { defer wg.Done(); a.heartbeatLoop(ctx) }()
	go func() { defer wg.Done(); a.pollLoop(ctx) }()

	<-ctx.Done()
	return nil
}

func (a *Agent) servicesEligible(ctx context.Context) bool {
	if a.shuttingDown.Load() || (ctx != nil && ctx.Err() != nil) {
		return false
	}
	a.cfgMu.RLock()
	paused := a.cfg.Consent.Paused
	a.cfgMu.RUnlock()
	if paused {
		return false
	}
	a.activeMu.Lock()
	revoked := a.revoked
	a.activeMu.Unlock()
	if revoked {
		return false
	}
	if a.detector != nil {
		snap := a.detector.Snapshot(ctx)
		if !snap.IsIdle || snap.UserActive || snap.InQuietHours {
			return false
		}
	}
	return true
}

func (a *Agent) drainHostsLocked() {
	hosts := make([]*services.WorkerServiceHost, 0, len(a.svcHosts))
	for _, h := range a.svcHosts {
		hosts = append(hosts, h)
	}
	services.DrainHostsConcurrently(hosts...)
}

func (a *Agent) reconcileServices(ctx context.Context) {
	if len(a.svcHosts) == 0 {
		return
	}
	a.svcMu.Lock()
	defer a.svcMu.Unlock()
	if a.servicesEligible(ctx) {
		for _, h := range a.svcHosts {
			if err := h.Start(); err != nil {
				log.Printf("failed to start opted-in service: %v", err)
			}
		}
		return
	}
	a.drainHostsLocked()
}

func (a *Agent) startEnabledServicesIfIdle(ctx context.Context) {
	a.reconcileServices(ctx)
}

func (a *Agent) drainAllServicesAsync() {
	if len(a.svcHosts) == 0 {
		return
	}
	if a.beforeDrainHook != nil {
		a.beforeDrainHook()
	}
	a.reconcileServices(context.Background())
}

func (a *Agent) drainAllServices() {
	a.shuttingDown.Store(true)
	if len(a.svcHosts) == 0 {
		return
	}
	a.svcMu.Lock()
	defer a.svcMu.Unlock()
	a.drainHostsLocked()
}

func (a *Agent) spawnAsyncServiceReconcile() {
	if len(a.svcHosts) == 0 {
		return
	}
	a.svcWG.Add(1)
	go func() {
		defer a.svcWG.Done()
		a.drainAllServicesAsync()
	}()
}

func (a *Agent) handleIPC(req types.LocalIPCRequest) types.LocalIPCResponse {
	if a.shuttingDown.Load() && req.Action != "status" {
		return types.LocalIPCResponse{OK: false, Error: "worker is shutting down"}
	}
	switch req.Action {
	case "status":
		return a.buildIPCStatus("ok")
	case "pause":
		a.cfgMu.Lock()
		a.cfg.Consent.Paused = true
		saveErr := SaveConfig(a.dataDir, a.cfg)
		a.cfgMu.Unlock()
		reason := req.Reason
		if reason == "" {
			reason = "owner_pause_now"
		}
		_, finalizing := a.triggerPreemption(reason)
		a.spawnAsyncServiceReconcile()
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = a.sendHeartbeat(ctx)
		}()
		msg := "paused by owner"
		if finalizing {
			msg = "paused by owner (finalizing already-completed job result; no new jobs will start)"
		}
		resp := a.buildIPCStatus(msg)
		if finalizing {
			resp.Finalizing = true
		}
		if saveErr != nil {
			resp.OK = false
			resp.Error = "paused in memory, but failed to persist worker config: " + saveErr.Error()
		}
		return resp
	case "resume":
		a.cfgMu.Lock()
		prevPaused := a.cfg.Consent.Paused
		a.cfg.Consent.Paused = false
		saveErr := SaveConfig(a.dataDir, a.cfg)
		if saveErr != nil {
			// Restore previous state so a paused worker stays paused and an active worker stays honest.
			a.cfg.Consent.Paused = prevPaused
		}
		a.cfgMu.Unlock()
		if saveErr != nil {
			resp := a.buildIPCStatus("resume failed")
			resp.OK = false
			resp.Error = "failed to persist worker config: " + saveErr.Error()
			return resp
		}
		a.startEnabledServicesIfIdle(context.Background())
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = a.sendHeartbeat(ctx)
		}()
		return a.buildIPCStatus("resumed")
	case "report_idle":
		a.detector.ReportIdle(req.IdleSeconds, req.UserActive, req.Source)
		if req.UserActive {
			a.triggerPreemption("owner_activity_detected")
			a.spawnAsyncServiceReconcile()
		}
		return a.buildIPCStatus("idle updated")
	case "simulate_activity":
		src := req.Source
		if src == "" {
			src = "simulated_owner_activity"
		}
		a.detector.ReportActivity(src)
		a.triggerPreemption(src)
		a.spawnAsyncServiceReconcile()
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = a.sendHeartbeat(ctx)
		}()
		return a.buildIPCStatus("owner activity triggered preemption")
	case "revoke":
		reason := req.Reason
		if reason == "" {
			reason = "worker_owner_ipc_revoke"
		}
		coordRevoked, err := a.SelfRevokeWithOptions(context.Background(), reason, req.ForceLocal)
		a.cfgMu.RLock()
		wid := a.cfg.WorkerID
		a.cfgMu.RUnlock()
		if err != nil && !req.ForceLocal {
			return types.LocalIPCResponse{OK: false, WorkerID: wid, CoordinatorRevoked: false, Error: err.Error()}
		}
		msg := "worker pairing revoked on coordinator"
		if !coordRevoked {
			msg = "local credentials removed without coordinator confirmation"
		}
		return types.LocalIPCResponse{OK: true, WorkerID: wid, Status: types.WorkerRevoked, CoordinatorRevoked: coordRevoked, Message: msg}
	default:
		return types.LocalIPCResponse{OK: false, Error: "unknown IPC action: " + req.Action}
	}
}

func (a *Agent) buildIPCStatus(msg string) types.LocalIPCResponse {
	snap := a.detector.Snapshot(context.Background())
	a.cfgMu.RLock()
	cfg := a.cfg
	a.cfgMu.RUnlock()
	a.activeMu.Lock()
	activeJob := a.activeJobID
	finalizing := a.activeFinalizing
	revoked := a.revoked
	a.activeMu.Unlock()
	return types.LocalIPCResponse{
		OK:          true,
		Message:     msg,
		WorkerID:    cfg.WorkerID,
		Status:      a.currentStatus(cfg, snap, activeJob, revoked),
		Paused:      cfg.Consent.Paused,
		OptedIn:     cfg.Consent.OptedIn,
		ActiveJobID: activeJob,
		Finalizing:  finalizing,
		Idle:        &snap,
	}
}

func (a *Agent) currentStatus(cfg Config, snap types.IdleSnapshot, activeJob string, revoked bool) types.WorkerStatus {
	switch {
	case revoked:
		return types.WorkerRevoked
	case cfg.Consent.Paused:
		return types.WorkerPaused
	case activeJob != "":
		return types.WorkerBusy
	case cfg.LocalToCoordinator && cfg.Consent.OptedIn:
		return types.WorkerIdle
	case cfg.Consent.OptedIn && snap.IsIdle && !snap.UserActive && !snap.InQuietHours:
		return types.WorkerIdle
	default:
		return types.WorkerPaired
	}
}

func (a *Agent) triggerPreemption(reason string) (wasActive, wasFinalizing bool) {
	a.activeMu.Lock()
	defer a.activeMu.Unlock()
	wasActive = a.activeJobID != "" || len(a.activeSlots) > 0
	wasFinalizing = a.activeFinalizing
	if a.activeSlots != nil {
		for _, slot := range a.activeSlots {
			wasFinalizing = wasFinalizing || slot.finalizing
			if slot.yield != nil {
				if a.yieldReason == "" {
					a.yieldReason = reason
				}
				select {
				case <-slot.yield:
				default:
					close(slot.yield)
				}
			}
		}
	}
	// Keep compatibility for tests and older in-process callers that set the legacy slot fields.
	if a.activeYield != nil {
		if a.yieldReason == "" {
			a.yieldReason = reason
		}
		select {
		case <-a.activeYield:
		default:
			close(a.activeYield)
		}
	}
	return wasActive, wasFinalizing
}

// RevokeWithCoordinator sends a self-revoke request using stored mTLS credentials (used when the
// worker agent is not currently running). HTTP 200 or 401/403 (already revoked) counts as confirmed.
func RevokeWithCoordinator(ctx context.Context, cfg Config, reason string) error {
	caPEM, err := os.ReadFile(cfg.CACertPath)
	if err != nil {
		return fmt.Errorf("read CA cert: %w", err)
	}
	certPEM, err := os.ReadFile(cfg.ClientCertPath)
	if err != nil {
		return fmt.Errorf("read worker cert: %w", err)
	}
	keyPEM, err := os.ReadFile(cfg.ClientKeyPath)
	if err != nil {
		return fmt.Errorf("read worker key: %w", err)
	}
	tlsCfg, err := pki.WorkerMTLSConfig(caPEM, certPEM, keyPEM)
	if err != nil {
		return err
	}
	cli := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}
	body, _ := json.Marshal(map[string]string{"reason": reason})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(cfg.CoordinatorURL, "/")+"/api/v1/worker/self-revoke", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return fmt.Errorf("contact coordinator for revocation: %w", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("coordinator rejected revocation (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return nil
}

// SelfRevoke revokes this worker's pairing on the coordinator, removes local certs, and stops the agent.
// Local credentials are kept if the coordinator cannot confirm revocation.
func (a *Agent) SelfRevoke(ctx context.Context, reason string) error {
	_, err := a.SelfRevokeWithOptions(ctx, reason, false)
	return err
}

// SelfRevokeWithOptions revokes on the coordinator before removing local credentials. When forceLocal
// is true, local credentials are removed even if the coordinator is unreachable, returning
// coordinatorRevoked=false so callers report the state honestly.
func (a *Agent) SelfRevokeWithOptions(ctx context.Context, reason string, forceLocal bool) (coordinatorRevoked bool, err error) {
	body, _ := json.Marshal(map[string]string{"reason": reason})
	postErr := a.postMTLS(ctx, "/api/v1/worker/self-revoke", body, nil)
	confirmed := postErr == nil || errors.Is(postErr, ErrRevoked)
	if !confirmed && !forceLocal {
		return false, fmt.Errorf("coordinator revocation failed: %w", postErr)
	}

	a.triggerPreemption(reason)
	a.drainAllServices()
	a.activeMu.Lock()
	a.revoked = true
	a.activeMu.Unlock()
	a.cfgMu.RLock()
	certPath := a.cfg.ClientCertPath
	keyPath := a.cfg.ClientKeyPath
	a.cfgMu.RUnlock()
	_ = os.Remove(certPath)
	_ = os.Remove(keyPath)
	a.cancelAgent()
	if confirmed {
		return true, nil
	}
	return false, postErr
}

func (a *Agent) idleWatcherLoop(ctx context.Context) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.idleWatcherTick(ctx)
		}
	}
}

func (a *Agent) idleWatcherTick(ctx context.Context) {
	snap := a.detector.Snapshot(ctx)
	a.cfgMu.RLock()
	paused := a.cfg.Consent.Paused
	a.cfgMu.RUnlock()
	if paused || !snap.IsIdle || snap.UserActive || snap.InQuietHours {
		reason := "owner_activity"
		if paused {
			reason = "owner_pause_now"
		} else if snap.InQuietHours {
			reason = "quiet_hours"
		}
		a.triggerPreemption(reason)
		if a.beforeWatcherDrainHook != nil {
			a.beforeWatcherDrainHook()
		}
		a.reconcileServices(ctx)
		return
	}
	a.startEnabledServicesIfIdle(ctx)
}

func (a *Agent) heartbeatLoop(ctx context.Context) {
	a.cfgMu.RLock()
	interval := time.Duration(a.cfg.HeartbeatIntervalSec) * time.Second
	a.cfgMu.RUnlock()
	if interval <= 0 {
		interval = 3 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := a.sendHeartbeat(ctx); errors.Is(err, ErrRevoked) {
				log.Printf("worker revoked by coordinator — halting immediately")
				a.activeMu.Lock()
				a.revoked = true
				a.activeMu.Unlock()
				a.triggerPreemption("certificate_revoked")
				a.drainAllServices()
				a.cancelAgent()
				return
			}
		}
	}
}

func (a *Agent) sendHeartbeat(ctx context.Context) error {
	a.cfgMu.RLock()
	cfg := a.cfg
	a.cfgMu.RUnlock()
	snap := a.detector.Snapshot(ctx)
	caps := ProbeCapabilities(a.dataDir, a.mapper, a.modelCache)
	caps.IsLocal = cfg.LocalToCoordinator
	a.activeMu.Lock()
	activeJob := a.activeJobID
	revoked := a.revoked
	a.activeMu.Unlock()
	svcs := make([]types.ServiceRegistration, 0, len(a.svcHosts))
	for _, h := range a.svcHosts {
		svcs = append(svcs, h.Registration())
	}
	req := types.HeartbeatRequest{
		Status:       a.currentStatus(cfg, snap, activeJob, revoked),
		Capabilities: caps,
		Consent:      cfg.Consent,
		Idle:         snap,
		Services:     svcs,
	}
	body, _ := json.Marshal(req)
	return a.postMTLS(ctx, "/api/v1/worker/heartbeat", body, nil)
}

func (a *Agent) pollLoop(ctx context.Context) {
	a.cfgMu.RLock()
	interval := time.Duration(a.cfg.PollIntervalMS) * time.Millisecond
	a.cfgMu.RUnlock()
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.cfgMu.RLock()
			cfg := a.cfg
			a.cfgMu.RUnlock()
			snap := a.detector.Snapshot(ctx)
			if !cfg.Consent.OptedIn || cfg.Consent.Paused || !snap.IsIdle || snap.UserActive || snap.InQuietHours {
				continue
			}
			caps := ProbeCapabilities(a.dataDir, a.mapper, a.modelCache)
			caps.IsLocal = cfg.LocalToCoordinator
			if overloaded, _ := scheduler.CheckResourcePressure(&types.Worker{Capabilities: caps, Consent: cfg.Consent}); overloaded {
				continue
			}
			var resp types.PollResponse
			if err := a.postMTLS(ctx, "/api/v1/worker/poll", []byte(`{}`), &resp); err != nil {
				if errors.Is(err, ErrRevoked) {
					a.cancelAgent()
					return
				}
				continue
			}
			if resp.Assigned && resp.Job != nil && resp.Lease != nil {
				a.jobWG.Add(1)
				go func(job types.Job, lease types.Lease) {
					defer a.jobWG.Done()
					a.executeLease(ctx, job, lease)
				}(*resp.Job, *resp.Lease)
			}
		}
	}
}

func (a *Agent) executeLease(ctx context.Context, job types.Job, lease types.Lease) {
	yieldCh := make(chan struct{})
	a.activeMu.Lock()
	if a.activeSlots == nil {
		a.activeSlots = make(map[int64]*activeSlot)
	}
	a.activeSlots[lease.ID] = &activeSlot{jobID: job.ID, yield: yieldCh}
	if a.activeJobID == "" {
		a.activeJobID = job.ID
		a.activeYield = yieldCh
	}
	if len(a.activeSlots) == 1 {
		a.yieldReason = ""
	}
	a.activeMu.Unlock()

	defer func() {
		a.activeMu.Lock()
		delete(a.activeSlots, lease.ID)
		a.activeFinalizing = false
		a.activeJobID = ""
		a.activeYield = nil
		for _, slot := range a.activeSlots {
			if a.activeJobID == "" {
				a.activeJobID = slot.jobID
				a.activeYield = slot.yield
			}
			a.activeFinalizing = a.activeFinalizing || slot.finalizing
		}
		if len(a.activeSlots) == 0 {
			a.yieldReason = ""
		}
		a.activeMu.Unlock()
	}()

	// Fail-closed local capability & consent re-check immediately before execution.
	a.cfgMu.RLock()
	cfg := a.cfg
	a.cfgMu.RUnlock()
	snap := a.detector.Snapshot(ctx)
	caps := ProbeCapabilities(a.dataDir, a.mapper, a.modelCache)
	caps.IsLocal = cfg.LocalToCoordinator
	localWorker := &types.Worker{
		ID:           cfg.WorkerID,
		Status:       types.WorkerIdle,
		LastSeenAt:   &snap.UpdatedAt,
		Capabilities: caps,
		Consent:      cfg.Consent,
		Idle:         snap,
	}
	if ok, reasons := scheduler.Match(localWorker, &job, time.Now().UTC(), 0); !ok {
		a.reportYield(ctx, lease.ID, "local fail-closed mismatch: "+strings.Join(reasons, "; "), job.Checkpoint, nil)
		return
	}

	ad, ok := a.registry.Get(job.Adapter)
	if !ok {
		ad, ok = a.registry.Get(string(job.Family))
	}
	if !ok {
		a.reportFail(ctx, lease.ID, "unsupported adapter: "+job.Adapter, false, nil)
		return
	}

	workDir := filepath.Join(a.dataDir, "work", fmt.Sprintf("%s_%d", job.ID, lease.ID))
	stagingDir := storage.StagingDir(a.dataDir, job.ID, lease.ID)
	defer os.RemoveAll(workDir)

	var logMu sync.Mutex
	var logs []types.LogChunk
	var cpMu sync.Mutex
	latestCP := job.Checkpoint

	logFn := func(stream, line string) {
		logMu.Lock()
		logs = append(logs, types.LogChunk{Stream: stream, Content: line, CreatedAt: time.Now().UTC()})
		logMu.Unlock()
	}
	cpFn := func(cp json.RawMessage) error {
		cpMu.Lock()
		latestCP = cp
		cpMu.Unlock()
		return nil
	}

	// Background lease heartbeat keeps lease alive and aborts immediately on revoke/cancel/stale lease.
	hbCtx, hbCancel := context.WithCancel(ctx)
	defer hbCancel()
	hbStop := make(chan struct{})
	hbDone := make(chan struct{})
	leaseDur := time.Duration(job.RetryPolicy.LeaseDurationSec) * time.Second
	if leaseDur <= 0 {
		leaseDur = 60 * time.Second
	}
	hbInterval := leaseDur / 3
	if hbInterval < 250*time.Millisecond {
		hbInterval = 250 * time.Millisecond
	}
	if hbInterval > 2*time.Second {
		hbInterval = 2 * time.Second
	}
	var finalizing atomic.Bool
	var completing atomic.Bool
	var lastHBSucceededNano atomic.Int64
	lastHBSucceededNano.Store(time.Now().UnixNano())
	uploadCtx, uploadCancel := context.WithCancel(ctx)
	defer uploadCancel()

	var hbStopped bool
	stopHB := func() {
		if !hbStopped {
			hbStopped = true
			close(hbStop)
			hbCancel()
			<-hbDone
		}
	}
	defer stopHB()

	go func() {
		defer close(hbDone)
		t := time.NewTicker(hbInterval)
		defer t.Stop()
		pressureStrikes := 0
		for {
			select {
			case <-hbStop:
				return
			case <-t.C:
				if !finalizing.Load() {
					if reason := criticalPressureReason(probeLiveResourceCapabilities(a.dataDir)); reason != "" {
						pressureStrikes++
						if pressureStrikes >= 2 {
							a.triggerPreemption("resource_pressure: " + reason)
							return
						}
					} else {
						pressureStrikes = 0
					}
				}
				var batch []types.LogChunk
				if !finalizing.Load() {
					logMu.Lock()
					batch = logs
					logs = nil
					logMu.Unlock()
				}
				cpMu.Lock()
				cpSnap := latestCP
				cpMu.Unlock()
				body, _ := json.Marshal(types.LeaseHeartbeatRequest{Checkpoint: cpSnap, Logs: batch})
				var hbResp types.LeaseHeartbeatResponse
				err := a.postMTLS(hbCtx, fmt.Sprintf("/api/v1/worker/leases/%d/heartbeat", lease.ID), body, &hbResp)
				if hbCtx.Err() != nil {
					return
				}
				if err == nil {
					lastHBSucceededNano.Store(time.Now().UnixNano())
				}
				if completing.Load() {
					if errors.Is(err, ErrRevoked) || (err != nil && strings.HasPrefix(err.Error(), "HTTP 4")) {
						// Lease already transitioned (e.g., to promoting/completed) or was revoked; stop heartbeating quietly.
						return
					}
					continue
				}
				if finalizing.Load() {
					if hbResp.Cancel || errors.Is(err, ErrRevoked) || (err != nil && strings.HasPrefix(err.Error(), "HTTP 4")) {
						a.triggerPreemption("lease_lost_or_canceled")
						uploadCancel()
						return
					}
					continue
				}
				if err != nil || hbResp.Cancel {
					a.triggerPreemption("lease_lost_or_canceled")
					uploadCancel()
					return
				}
			}
		}
	}()

	grace := time.Duration(cfg.Consent.GracePeriodSec) * time.Second
	if grace <= 0 {
		grace = 10 * time.Second
	}

	res, err := ad.Run(ctx, &adapters.ExecutionContext{
		Job:        job,
		Lease:      lease,
		WorkDir:    workDir,
		StagingDir: stagingDir,
		YieldFile:  filepath.Join(stagingDir, ".yield"),
		YieldCh:    yieldCh,
		PathMapper: a.mapper,
		ModelCache: a.modelCache,
		ProcRunner: a.procRunner,
		Limits: procgroup.Limits{
			CPUPercent:  cfg.Consent.CPUPercentCap,
			MemoryMB:    cfg.Consent.MemoryMBCap,
			GracePeriod: grace,
		},
		RestrictedWindowsUser: cfg.RestrictedWindowsUser,
		LogFunc:               logFn,
		CheckpointFunc:        cpFn,
	})

	logMu.Lock()
	remainingLogs := logs
	logs = nil
	logMu.Unlock()
	cpMu.Lock()
	finalCP := latestCP
	cpMu.Unlock()

	if errors.Is(err, adapters.ErrYielded) || (res != nil && res.Yielded) {
		stopHB()
		a.activeMu.Lock()
		reason := a.yieldReason
		a.activeMu.Unlock()
		if reason == "" {
			reason = "owner_activity"
		}
		if res != nil && len(res.Checkpoint) > 0 {
			finalCP = res.Checkpoint
		}
		a.reportYield(ctx, lease.ID, reason, finalCP, remainingLogs)
		_ = os.RemoveAll(stagingDir)
		return
	}
	if err != nil {
		stopHB()
		a.reportFail(ctx, lease.ID, err.Error(), true, remainingLogs)
		_ = os.RemoveAll(stagingDir)
		return
	}

	// Keep renewing the lease throughout artifact upload so slow transfers do not expire it,
	// while still honoring owner pause / preemption signals immediately via yieldCh.
	finalizing.Store(true)
	if res.Manifest != nil && res.Manifest.Kind == "small_http" {
		uploadDone := make(chan struct{})
		go func() {
			select {
			case <-yieldCh:
				uploadCancel()
			case <-uploadDone:
			}
		}()
		var uploadErr error
		for _, ent := range res.Manifest.Entries {
			select {
			case <-yieldCh:
				uploadErr = adapters.ErrYielded
			default:
			}
			if uploadErr != nil {
				break
			}
			full := filepath.Join(res.StagingDir, filepath.FromSlash(ent.RelPath))
			data, rErr := os.ReadFile(full)
			if rErr != nil {
				uploadErr = fmt.Errorf("read artifact: %w", rErr)
				break
			}
			u := fmt.Sprintf("/api/v1/worker/leases/%d/artifacts?name=%s", lease.ID, url.QueryEscape(ent.RelPath))
			if err := a.postRawMTLS(uploadCtx, u, data); err != nil {
				uploadErr = fmt.Errorf("upload artifact: %w", err)
				break
			}
		}
		close(uploadDone)
		if uploadErr != nil {
			preempted := errors.Is(uploadErr, adapters.ErrYielded)
			if !preempted {
				select {
				case <-yieldCh:
					preempted = true
				default:
				}
			}
			stopHB()
			if preempted {
				a.activeMu.Lock()
				reason := a.yieldReason
				a.activeMu.Unlock()
				if reason == "" {
					reason = "owner_activity"
				}
				if reason != "lease_lost_or_canceled" {
					a.reportYield(ctx, lease.ID, reason, finalCP, remainingLogs)
				}
			} else {
				a.reportFail(ctx, lease.ID, uploadErr.Error(), true, remainingLogs)
			}
			_ = os.RemoveAll(stagingDir)
			return
		}
	}

	if a.beforeCompleteHook != nil {
		a.beforeCompleteHook()
	}
	// Atomically check for pause/preemption and enter activeFinalizing under a.activeMu.
	// Entering activeFinalizing is the point of no return for the initial /complete RPC attempt:
	// a pause arriving immediately afterward atomically observes Finalizing=true, blocks new jobs,
	// and halts any subsequent /complete retries if this attempt does not settle as complete.
	// Note that completeAttemptTimeout bounds the worker client wait time and does not cancel
	// coordinator-side promotion once accepted.
	a.activeMu.Lock()
	select {
	case <-yieldCh:
		reason := a.yieldReason
		a.activeMu.Unlock()
		stopHB()
		if reason == "" {
			reason = "owner_activity"
		}
		if reason != "lease_lost_or_canceled" {
			a.reportYield(ctx, lease.ID, reason, finalCP, remainingLogs)
		}
		_ = os.RemoveAll(stagingDir)
		return
	default:
		a.activeFinalizing = true
		if slot := a.activeSlots[lease.ID]; slot != nil {
			slot.finalizing = true
		}
		a.activeMu.Unlock()
	}
	completing.Store(true)
	compBody, _ := json.Marshal(types.CompleteRequest{Manifest: res.Manifest, Logs: remainingLogs})
	compPath := fmt.Sprintf("/api/v1/worker/leases/%d/complete", lease.ID)
	a.cfgMu.RLock()
	delays := append([]time.Duration(nil), a.completeRetryDelays...)
	retryTimeout := a.completeRetryTimeout
	attemptTimeout := a.completeAttemptTimeout
	a.cfgMu.RUnlock()
	if attemptTimeout <= 0 {
		attemptTimeout = 10 * time.Second
	}
	if len(delays) == 0 {
		delays = []time.Duration{
			250 * time.Millisecond,
			500 * time.Millisecond,
			1 * time.Second,
			2 * time.Second,
			4 * time.Second,
			5 * time.Second,
		}
	}
	if retryTimeout <= 0 {
		retryTimeout = 2 * leaseDur
		if retryTimeout < 30*time.Second {
			retryTimeout = 30 * time.Second
		}
	}
	deadline := time.Now().Add(retryTimeout)
	pausedDuringComplete := false
	var compErr error
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			select {
			case <-yieldCh:
				pausedDuringComplete = true
				goto completeDone
			default:
			}
		}
		attemptCtx, attemptCancel := context.WithTimeout(ctx, attemptTimeout)
		var retryDone chan struct{}
		if attempt > 0 {
			// Retry attempts (attempt > 0) abort immediately if the owner pauses mid-request.
			retryDone = make(chan struct{})
			go func() {
				select {
				case <-yieldCh:
					attemptCancel()
				case <-retryDone:
				}
			}()
		}
		compErr = a.postMTLS(attemptCtx, compPath, compBody, nil)
		if retryDone != nil {
			close(retryDone)
		}
		attemptCancel()
		if attempt > 0 && compErr != nil {
			select {
			case <-yieldCh:
				pausedDuringComplete = true
				goto completeDone
			default:
			}
		}
		if compErr == nil || errors.Is(compErr, ErrRevoked) || strings.HasPrefix(compErr.Error(), "HTTP 4") {
			break
		}
		hbFresh := time.Since(time.Unix(0, lastHBSucceededNano.Load())) < leaseDur
		if !time.Now().Before(deadline) && !hbFresh {
			break
		}
		idx := attempt
		if idx >= len(delays) {
			idx = len(delays) - 1
		}
		wait := delays[idx]
		if !hbFresh {
			if rem := time.Until(deadline); wait > rem {
				wait = rem
			}
		}
		if wait <= 0 {
			break
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			compErr = ctx.Err()
			goto completeDone
		case <-yieldCh:
			timer.Stop()
			pausedDuringComplete = true
			goto completeDone
		case <-timer.C:
		}
	}
completeDone:
	stopHB()
	if pausedDuringComplete {
		a.activeMu.Lock()
		reason := a.yieldReason
		a.activeMu.Unlock()
		if reason == "" {
			reason = "owner_activity"
		}
		if reason != "lease_lost_or_canceled" {
			a.reportYield(ctx, lease.ID, reason, finalCP, remainingLogs)
		}
		_ = os.RemoveAll(stagingDir)
		return
	}
	if compErr != nil {
		log.Printf("complete lease %d rejected: %v", lease.ID, compErr)
	}
	_ = os.RemoveAll(stagingDir)
}

func (a *Agent) reportYield(ctx context.Context, leaseID int64, reason string, cp json.RawMessage, logs []types.LogChunk) {
	body, _ := json.Marshal(types.YieldRequest{Reason: reason, Checkpoint: cp, Logs: logs})
	_ = a.postMTLS(ctx, fmt.Sprintf("/api/v1/worker/leases/%d/yield", leaseID), body, nil)
}

func (a *Agent) reportFail(ctx context.Context, leaseID int64, errMsg string, retryable bool, logs []types.LogChunk) {
	body, _ := json.Marshal(types.FailRequest{Error: errMsg, Retryable: retryable, Logs: logs})
	_ = a.postMTLS(ctx, fmt.Sprintf("/api/v1/worker/leases/%d/fail", leaseID), body, nil)
}

func (a *Agent) postMTLS(ctx context.Context, path string, body []byte, out any) error {
	a.cfgMu.RLock()
	baseURL := a.cfg.CoordinatorURL
	a.cfgMu.RUnlock()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return ErrRevoked
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

func (a *Agent) postRawMTLS(ctx context.Context, path string, data []byte) error {
	a.cfgMu.RLock()
	baseURL := a.cfg.CoordinatorURL
	a.cfgMu.RUnlock()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respData, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return ErrRevoked
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respData)))
	}
	return nil
}

func criticalPressureReason(caps types.CapabilityRecord) string {
	if !caps.LiveResourcesSampled {
		return ""
	}
	if caps.RAMMB > 0 {
		avail := caps.AvailableRAMMB
		if avail < 0 {
			avail = 0
		} else if avail > caps.RAMMB {
			avail = caps.RAMMB
		}
		usedPct := ((caps.RAMMB - avail) * 100) / caps.RAMMB
		if usedPct >= 95 && avail < 256 {
			return fmt.Sprintf("critical host memory pressure (%d%% used, %d MB available)", usedPct, avail)
		}
	}
	if caps.FreeDiskMB < 256 {
		return fmt.Sprintf("critical low disk space (%d MB free)", caps.FreeDiskMB)
	}
	return ""
}
