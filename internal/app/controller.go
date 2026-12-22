package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"columbina/internal/autostart"
	"columbina/internal/cache"
	"columbina/internal/coordinator"
	"columbina/internal/desktop"
	"columbina/internal/localipc"
	"columbina/internal/storage"
	"columbina/internal/tray"
	"columbina/internal/types"
	"columbina/internal/updater"
	"columbina/internal/worker"
)

// Options configures the unified Columbina Desktop App runtime.
type Options struct {
	DataDir             string
	ListenAddr          string
	Version             string
	Minimized           bool
	NoBrowser           bool
	NoTray              bool
	CoordinatorAdminURL string
	CoordinatorMTLSURL  string
	UpdateClient        *updater.GitHubClient
}

func shouldStartTray(goos string, opts Options) bool {
	return goos == "windows" && !opts.NoTray
}

// UpdateState represents the live version-checker and self-updater state exposed to the GUI.
type UpdateState struct {
	Status          string `json:"status"`
	CurrentVersion  string `json:"current_version"`
	LatestVersion   string `json:"latest_version,omitempty"`
	UpdateAvailable bool   `json:"update_available"`
	ReleaseURL      string `json:"release_url,omitempty"`
	ReleaseNotes    string `json:"release_notes,omitempty"`
	PublishedAt     string `json:"published_at,omitempty"`
	AssetName       string `json:"asset_name,omitempty"`
	AssetSize       int64  `json:"asset_size,omitempty"`
	ExecutablePath  string `json:"executable_path,omitempty"`
	CheckedAt       string `json:"checked_at,omitempty"`
	Message         string `json:"message,omitempty"`
	Error           string `json:"error,omitempty"`
}

// Controller manages the Desktop App HTTP server, in-process coordinator & worker lifecycles,
// Windows/Linux run-on-boot registration, optional system tray icon, and self-updater.
type Controller struct {
	opts        Options
	coordOpMu   sync.Mutex
	workerOpMu  sync.Mutex
	mu          sync.Mutex
	appCfg      AppConfig
	coordSrv    *coordinator.Server
	workerAg    *worker.Agent
	workerCan   context.CancelFunc
	workerDn    chan error
	workerIPC   string
	stopTimeout time.Duration
	httpSrv     *http.Server
	boundAddr   string
	appCtx      context.Context
	appCancel   context.CancelFunc
	restartExe  string
	updateMu    sync.Mutex
	updateState UpdateState
	lastCheck   *updater.ReleaseCheck
}

// NewController initializes a Controller with persisted preferences from opts.DataDir.
func NewController(opts Options) *Controller {
	if opts.DataDir == "" {
		opts.DataDir = DefaultAppDataDir()
	}
	if opts.ListenAddr == "" {
		opts.ListenAddr = "127.0.0.1:8090"
	}
	if opts.Version == "" {
		opts.Version = "dev"
	}
	if opts.UpdateClient == nil {
		opts.UpdateClient = &updater.GitHubClient{}
	}
	exePath, _ := autostart.ExecutablePath()
	return &Controller{
		opts:   opts,
		appCfg: LoadAppConfig(opts.DataDir),
		updateState: UpdateState{
			Status:         "idle",
			CurrentVersion: opts.Version,
			ExecutablePath: exePath,
		},
	}
}

func (c *Controller) coordDir() string  { return filepath.Join(c.opts.DataDir, "coordinator") }
func (c *Controller) workerDir() string { return filepath.Join(c.opts.DataDir, "worker") }

// Addr returns the bound local GUI address after Start/Run begins serving.
func (c *Controller) Addr() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.boundAddr
}

// Handler returns the HTTP handler serving the Desktop App UI and local control API.
func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/app/ping", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "app": "columbina", "version": c.opts.Version})
	})
	mux.HandleFunc("GET /api/app/state", c.handleState)

	mux.HandleFunc("POST /api/app/coordinator/start", c.handleCoordStart)
	mux.HandleFunc("POST /api/app/coordinator/stop", c.handleCoordStop)
	mux.HandleFunc("PUT /api/app/coordinator/config", c.handleCoordConfig)

	mux.HandleFunc("POST /api/app/worker/pair", c.handleWorkerPair)
	mux.HandleFunc("POST /api/app/worker/start", c.handleWorkerStart)
	mux.HandleFunc("POST /api/app/worker/stop", c.handleWorkerStop)
	mux.HandleFunc("POST /api/app/worker/pause", c.handleWorkerPause)
	mux.HandleFunc("POST /api/app/worker/resume", c.handleWorkerResume)
	mux.HandleFunc("POST /api/app/worker/revoke", c.handleWorkerRevoke)
	mux.HandleFunc("PUT /api/app/worker/config", c.handleWorkerConfig)

	mux.HandleFunc("GET /api/app/autostart", c.handleAutostartGet)
	mux.HandleFunc("POST /api/app/autostart/enable", c.handleAutostartEnable)
	mux.HandleFunc("POST /api/app/autostart/disable", c.handleAutostartDisable)

	mux.HandleFunc("GET /api/app/update/status", c.handleUpdateStatus)
	mux.HandleFunc("POST /api/app/update/check", c.handleUpdateCheck)
	mux.HandleFunc("POST /api/app/update/apply", c.handleUpdateApply)

	mux.HandleFunc("/api/app/coord/{path...}", c.handleCoordProxy)
	mux.HandleFunc("POST /api/app/quit", c.handleQuit)
	mux.Handle("/", desktop.Handler())
	return mux
}

// Run starts the Desktop App server, enforces single-instance reuse, auto-starts enabled roles,
// runs the Windows system tray helper in the desktop session, and opens the GUI window unless minimized.
func (c *Controller) Run(ctx context.Context) error {
	if err := os.MkdirAll(c.opts.DataDir, 0o700); err != nil {
		return err
	}

	// Single-instance check: if already running on ListenAddr, focus/re-open the GUI and exit cleanly.
	if c.opts.ListenAddr != "127.0.0.1:0" && c.opts.ListenAddr != ":0" && pingExisting(c.opts.ListenAddr) {
		if !c.opts.Minimized && !c.opts.NoBrowser {
			_ = desktop.OpenAppWindow("http://" + c.opts.ListenAddr)
		}
		return nil
	}

	ln, err := net.Listen("tcp", c.opts.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen desktop app %s: %w", c.opts.ListenAddr, err)
	}
	if exe, eErr := autostart.ExecutablePath(); eErr == nil {
		updater.CleanupStaleTemp(exe)
	}

	c.mu.Lock()
	c.boundAddr = ln.Addr().String()
	appCtx, appCancel := context.WithCancel(ctx)
	c.appCtx = appCtx
	c.appCancel = appCancel
	c.httpSrv = &http.Server{Handler: c.Handler()}
	c.mu.Unlock()
	defer appCancel()

	go func() {
		if err := c.httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("desktop app server error: %v", err)
		}
	}()

	guiURL := "http://" + c.Addr()
	log.Printf("Columbina Desktop App (%s) listening at %s", c.opts.Version, guiURL)

	// Silent non-blocking startup version check (LAN/offline friendly).
	go func() {
		timer := time.NewTimer(1500 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-appCtx.Done():
			return
		case <-timer.C:
			_, _ = c.checkForUpdates(appCtx, true)
		}
	}()

	// Auto-start Coordinator and/or Worker if opted into boot startup.
	c.mu.Lock()
	autoCoord := c.appCfg.Coordinator.AutoStart && c.opts.CoordinatorAdminURL == ""
	autoWorker := c.appCfg.Worker.AutoStart
	c.mu.Unlock()
	if autoCoord {
		if err := c.StartCoordinator(); err != nil {
			log.Printf("auto-start coordinator failed: %v", err)
		}
	}
	if autoWorker && c.isWorkerPaired() {
		if err := c.StartWorker(); err != nil {
			log.Printf("auto-start worker failed: %v", err)
		}
	}

	// On Windows interactive sessions, start the native system tray icon & GetLastInputInfo idle reporter.
	var trayDone chan struct{}
	if shouldStartTray(runtime.GOOS, c.opts) {
		trayDone = make(chan struct{})
		go func() {
			defer close(trayDone)
			ipcAddr := localipc.DefaultAddress(c.workerDir())
			_ = tray.Run(appCtx, tray.Options{
				IPCAddr: ipcAddr,
				Action:  "run",
				OnOpenGUI: func() {
					_ = desktop.OpenAppWindow(guiURL)
				},
				OnQuit: func() {
					appCancel()
				},
			})
		}()
	}

	if !c.opts.Minimized && !c.opts.NoBrowser {
		go func() {
			time.Sleep(150 * time.Millisecond)
			_ = desktop.OpenAppWindow(guiURL)
		}()
	}

	<-appCtx.Done()
	c.shutdownAll()
	if trayDone != nil {
		select {
		case <-trayDone:
		case <-time.After(2 * time.Second):
		}
	}
	c.mu.Lock()
	restartExe := c.restartExe
	c.mu.Unlock()
	if restartExe != "" {
		if err := spawnRestartedApp(restartExe, c.opts); err != nil {
			log.Printf("restart updated binary failed: %v", err)
		}
	}
	return nil
}

func (c *Controller) shutdownAll() {
	_ = c.StopWorker()
	_ = c.StopCoordinator()
	c.mu.Lock()
	srv := c.httpSrv
	c.mu.Unlock()
	if srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}
}

func pingExisting(addr string) bool {
	cli := &http.Client{Timeout: 500 * time.Millisecond}
	resp, err := cli.Get("http://" + addr + "/api/app/ping")
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// StartCoordinator starts the embedded coordinator server if not already running.
func (c *Controller) StartCoordinator() error {
	c.coordOpMu.Lock()
	defer c.coordOpMu.Unlock()
	return c.startCoordinatorLocked()
}

func (c *Controller) startCoordinatorLocked() error {
	c.mu.Lock()
	if c.coordSrv != nil {
		c.mu.Unlock()
		return nil
	}
	cfg := c.appCfg.Coordinator
	c.mu.Unlock()

	srv, err := coordinator.New(coordinator.Config{
		DataDir:             c.coordDir(),
		MTLSListen:          cfg.MTLSListen,
		AdminListen:         cfg.AdminListen,
		SharedMounts:        cfg.SharedMounts,
		RetentionDays:       cfg.RetentionDays,
		ExecutionPolicy:     cfg.ExecutionPolicy,
		RemoteFallbackWait:  time.Duration(cfg.RemoteFallbackSec) * time.Second,
		RemoteFallbackSet:   true,
		LocalWorkerEnabled:  cfg.LocalWorkerEnabled,
		LocalWorkerCPUCap:   cfg.LocalWorkerCPUCap,
		LocalWorkerMemoryMB: cfg.LocalWorkerMemoryMB,
	})
	if err != nil {
		return err
	}
	if err := srv.Start(); err != nil {
		return err
	}
	c.mu.Lock()
	c.coordSrv = srv
	c.mu.Unlock()
	return nil
}

// StopCoordinator gracefully shuts down the embedded coordinator server.
func (c *Controller) StopCoordinator() error {
	c.coordOpMu.Lock()
	defer c.coordOpMu.Unlock()
	return c.stopCoordinatorLocked()
}

func (c *Controller) stopCoordinatorLocked() error {
	c.mu.Lock()
	srv := c.coordSrv
	c.coordSrv = nil
	c.mu.Unlock()
	if srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(ctx)
}

func (c *Controller) isWorkerPaired() bool {
	cfg, err := worker.LoadConfig(c.workerDir())
	if err != nil {
		return false
	}
	return cfg.WorkerID != "" &&
		cfg.CoordinatorURL != "" &&
		cfg.CACertPath != "" &&
		cfg.ClientCertPath != "" &&
		cfg.ClientKeyPath != ""
}

// StartWorker starts the embedded opt-in worker agent if paired and not already running.
func (c *Controller) StartWorker() error {
	c.workerOpMu.Lock()
	defer c.workerOpMu.Unlock()
	return c.startWorkerLocked()
}

func (c *Controller) startWorkerLocked() error {
	c.mu.Lock()
	if c.workerAg != nil {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	wDir := c.workerDir()
	wCfg, err := worker.LoadConfig(wDir)
	if err != nil || wCfg.WorkerID == "" || wCfg.CACertPath == "" || wCfg.ClientCertPath == "" || wCfg.ClientKeyPath == "" {
		return errors.New("this PC is not paired yet; open Worker & Consent and pair it with a Coordinator token first")
	}
	if runtime.GOOS == "windows" {
		// Inside the unified desktop app, tray runs in the same interactive session.
		wCfg.RequireTrayTelemetry = true
	}
	ag, err := worker.NewAgent(wDir, wCfg)
	if err != nil {
		return err
	}
	wCtx, wCancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	c.mu.Lock()
	c.workerAg = ag
	c.workerCan = wCancel
	c.workerDn = done
	c.workerIPC = ag.IPCAddr()
	c.mu.Unlock()

	go func() {
		err := ag.Run(wCtx)
		// Clear running state BEFORE signaling done so immediate restarts never see stale workerAg.
		c.mu.Lock()
		if c.workerAg == ag {
			c.workerAg = nil
			c.workerCan = nil
			c.workerDn = nil
		}
		c.mu.Unlock()
		done <- err
		close(done)
	}()
	return nil
}

// StopWorker cleanly stops the embedded worker agent.
func (c *Controller) StopWorker() error {
	c.workerOpMu.Lock()
	defer c.workerOpMu.Unlock()
	return c.stopWorkerLocked()
}

func (c *Controller) stopWorkerLocked() error {
	c.mu.Lock()
	cancel := c.workerCan
	done := c.workerDn
	timeout := c.stopTimeout
	c.mu.Unlock()
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if cancel == nil {
		return nil
	}
	cancel()
	if done != nil {
		select {
		case <-done:
		case <-time.After(timeout):
			return errors.New("timed out waiting for worker to stop")
		}
	}
	return nil
}

func (c *Controller) handleState(w http.ResponseWriter, _ *http.Request) {
	hn, _ := os.Hostname()
	as, _ := autostart.Check("auto")

	c.mu.Lock()
	appCfg := c.appCfg
	coord := c.coordSrv
	wRunning := c.workerAg != nil
	wIPC := c.workerIPC
	c.mu.Unlock()

	coordState := map[string]any{
		"running": false,
		"config":  appCfg.Coordinator,
	}
	if coord != nil {
		_, port, _ := net.SplitHostPort(coord.MTLSAddr())
		ips := localLANIPs()
		host := primaryLANIP(ips)
		coordState["running"] = true
		coordState["mtls_addr"] = coord.MTLSAddr()
		coordState["admin_addr"] = coord.AdminAddr()
		coordState["mtls_url"] = fmt.Sprintf("https://%s:%s", host, port)
		coordState["ca_fingerprint"] = coord.CAFingerprint()
	} else if c.opts.CoordinatorAdminURL != "" {
		if target, err := parseCoordinatorAdminURL(c.opts.CoordinatorAdminURL); err == nil {
			coordState["running"] = true
			coordState["attached"] = true
			coordState["admin_addr"] = target.Host
			coordState["ca_fingerprint"] = c.attachedCoordinatorFingerprint(target)
			if c.opts.CoordinatorMTLSURL != "" {
				coordState["mtls_url"] = c.opts.CoordinatorMTLSURL
			}
		}
	}

	wDir := c.workerDir()
	wPaired := c.isWorkerPaired()
	wCfg := worker.DefaultConfig()
	if loaded, err := worker.LoadConfig(wDir); err == nil {
		wCfg = loaded
	}
	if wIPC == "" {
		wIPC = localipc.DefaultAddress(wDir)
	}
	var liveStatus *types.LocalIPCResponse
	if wRunning {
		if resp, err := localipc.Send(context.Background(), wIPC, types.LocalIPCRequest{Action: "status"}); err == nil {
			liveStatus = &resp
		}
	}
	_ = os.MkdirAll(wDir, 0o700)
	lru, _ := cache.NewLRUCache(filepath.Join(wDir, "model-cache"), 1024*1024*1024)
	caps := worker.ProbeCapabilities(wDir, storage.NewPathMapper(wCfg.StorageMounts), lru)
	lanIPs := localLANIPs()
	primaryIP := primaryLANIP(lanIPs)

	writeJSON(w, http.StatusOK, map[string]any{
		"version":        c.opts.Version,
		"hostname":       hn,
		"os":             runtime.GOOS,
		"arch":           runtime.GOARCH,
		"lan_ips":        lanIPs,
		"primary_lan_ip": primaryIP,
		"data_dir":       c.opts.DataDir,
		"autostart":      as,
		"update":         c.getUpdateState(),
		"coordinator":    coordState,
		"worker": map[string]any{
			"paired":       wPaired,
			"running":      wRunning,
			"auto_start":   appCfg.Worker.AutoStart,
			"config":       wCfg,
			"live_status":  liveStatus,
			"capabilities": caps,
		},
	})
}

func (c *Controller) handleCoordStart(w http.ResponseWriter, _ *http.Request) {
	if c.opts.CoordinatorAdminURL != "" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "coordinator is attached and cannot be started from this app"})
		return
	}
	if err := c.StartCoordinator(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleCoordStop(w http.ResponseWriter, _ *http.Request) {
	if c.opts.CoordinatorAdminURL != "" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "coordinator is attached and cannot be stopped from this app"})
		return
	}
	if err := c.StopCoordinator(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleCoordConfig(w http.ResponseWriter, r *http.Request) {
	if c.opts.CoordinatorAdminURL != "" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "attached coordinator configuration is managed by its service"})
		return
	}
	c.mu.Lock()
	body := c.appCfg.Coordinator
	c.mu.Unlock()
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if body.MTLSListen == "" {
		body.MTLSListen = "0.0.0.0:8443"
	}
	if body.AdminListen == "" {
		body.AdminListen = "127.0.0.1:8080"
	}
	if body.RetentionDays < 14 || body.RetentionDays > 30 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "retention_days must be between 14 and 30"})
		return
	}
	if body.ExecutionPolicy == "" {
		body.ExecutionPolicy = types.PolicyPreferRemote
	}
	if !types.ValidExecutionPolicy(body.ExecutionPolicy) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "execution_policy must be prefer_remote, prefer_local, or remote_only"})
		return
	}
	if body.RemoteFallbackSec < 0 || body.RemoteFallbackSec > 300 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "remote_fallback_sec must be between 0 and 300"})
		return
	}
	if body.LocalWorkerCPUCap < 5 || body.LocalWorkerCPUCap > 100 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "local_worker_cpu_cap must be between 5 and 100"})
		return
	}
	if body.LocalWorkerMemoryMB < 256 || body.LocalWorkerMemoryMB > 1048576 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "local_worker_memory_mb must be between 256 and 1048576"})
		return
	}
	if body.SharedMounts == nil {
		body.SharedMounts = map[string]string{}
	}
	c.coordOpMu.Lock()
	defer c.coordOpMu.Unlock()

	c.mu.Lock()
	wasRunning := c.coordSrv != nil
	c.appCfg.Coordinator = body
	err := SaveAppConfig(c.opts.DataDir, c.appCfg)
	c.mu.Unlock()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if wasRunning {
		_ = c.stopCoordinatorLocked()
		if err := c.startCoordinatorLocked(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "saved, restart failed: " + err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleWorkerPair(w http.ResponseWriter, r *http.Request) {
	var body struct {
		CoordinatorURL string `json:"coordinator_url"`
		Token          string `json:"token"`
		WorkerName     string `json:"worker_name"`
		CAFingerprint  string `json:"ca_fingerprint"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	c.workerOpMu.Lock()
	defer c.workerOpMu.Unlock()

	cfg, err := worker.LoadConfig(c.workerDir())
	if err != nil {
		cfg = worker.DefaultConfig()
	}
	// Reset stale identity/cert paths while preserving pre-saved owner consent and resource limits.
	cfg.WorkerID = ""
	cfg.CertSerial = ""
	cfg.CACertPath = ""
	cfg.ClientCertPath = ""
	cfg.ClientKeyPath = ""
	if strings.TrimSpace(body.WorkerName) != "" {
		cfg.WorkerName = strings.TrimSpace(body.WorkerName)
	}
	c.mu.Lock()
	wasRunning := c.workerAg != nil
	c.mu.Unlock()

	paired, err := worker.Pair(r.Context(), body.CoordinatorURL, body.Token, body.CAFingerprint, c.workerDir(), cfg)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if wasRunning {
		if err := c.stopWorkerLocked(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "paired, restart failed: " + err.Error()})
			return
		}
		if err := c.startWorkerLocked(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "paired, restart failed: " + err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusOK, paired)
}

func (c *Controller) handleWorkerStart(w http.ResponseWriter, _ *http.Request) {
	if err := c.StartWorker(); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleWorkerStop(w http.ResponseWriter, _ *http.Request) {
	if err := c.StopWorker(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleWorkerPause(w http.ResponseWriter, r *http.Request) {
	c.workerIPCAction(w, r, "pause", "desktop_app_pause_now")
}

func (c *Controller) handleWorkerResume(w http.ResponseWriter, r *http.Request) {
	c.workerIPCAction(w, r, "resume", "desktop_app_resume")
}

func (c *Controller) workerIPCAction(w http.ResponseWriter, r *http.Request, action, reason string) {
	c.mu.Lock()
	ipcAddr := c.workerIPC
	running := c.workerAg != nil
	c.mu.Unlock()
	if !running {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "worker is not running"})
		return
	}
	resp, err := localipc.Send(r.Context(), ipcAddr, types.LocalIPCRequest{Action: action, Reason: reason})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (c *Controller) handleWorkerRevoke(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ForceLocal bool   `json:"force_local"`
		Reason     string `json:"reason"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	if strings.TrimSpace(body.Reason) == "" {
		body.Reason = "desktop_app_revoke"
	}

	c.workerOpMu.Lock()
	defer c.workerOpMu.Unlock()

	c.mu.Lock()
	ipcAddr := c.workerIPC
	running := c.workerAg != nil
	c.mu.Unlock()

	coordRevoked := false
	wDir := c.workerDir()
	if running {
		resp, err := localipc.Send(r.Context(), ipcAddr, types.LocalIPCRequest{
			Action:     "revoke",
			Reason:     body.Reason,
			ForceLocal: body.ForceLocal,
		})
		if err != nil {
			if !body.ForceLocal {
				writeJSON(w, http.StatusBadGateway, map[string]any{
					"ok":                  false,
					"coordinator_revoked": false,
					"error":               "failed to revoke via worker IPC: " + err.Error(),
				})
				return
			}
		} else if !resp.OK && !body.ForceLocal {
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"ok":                  false,
				"coordinator_revoked": false,
				"error":               resp.Error,
			})
			return
		} else {
			coordRevoked = resp.CoordinatorRevoked
		}
		_ = c.stopWorkerLocked()
	} else if c.isWorkerPaired() {
		cfg, err := worker.LoadConfig(wDir)
		if err != nil {
			if !body.ForceLocal {
				writeJSON(w, http.StatusBadGateway, map[string]any{
					"ok":                  false,
					"coordinator_revoked": false,
					"error":               "load worker config for revocation: " + err.Error(),
				})
				return
			}
		} else if rErr := worker.RevokeWithCoordinator(r.Context(), cfg, body.Reason); rErr != nil {
			if !body.ForceLocal {
				writeJSON(w, http.StatusBadGateway, map[string]any{
					"ok":                  false,
					"coordinator_revoked": false,
					"error":               rErr.Error(),
				})
				return
			}
		} else {
			coordRevoked = true
		}
	}

	// Remove local pairing config & certs only after confirmed revocation or explicit force_local.
	_ = os.Remove(filepath.Join(wDir, "worker.json"))
	_ = os.Remove(filepath.Join(wDir, "worker.crt"))
	_ = os.Remove(filepath.Join(wDir, "worker.key"))
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                  true,
		"coordinator_revoked": coordRevoked,
		"local_removed":       true,
	})
}

func (c *Controller) handleWorkerConfig(w http.ResponseWriter, r *http.Request) {
	var body struct {
		AutoStart         *bool             `json:"auto_start"`
		OptedIn           *bool             `json:"opted_in"`
		MaxConcurrentJobs *int              `json:"max_concurrent_jobs"`
		AssumeIdle        *bool             `json:"assume_idle"`
		IdleThresholdSec  *int              `json:"idle_threshold_sec"`
		CPUPercentCap     *int              `json:"cpu_percent_cap"`
		MemoryMBCap       *int              `json:"memory_mb_cap"`
		GPUPolicy         *types.GPUPolicy  `json:"gpu_policy"`
		DiskCacheQuotaMB  *int              `json:"disk_cache_quota_mb"`
		GracePeriodSec    *int              `json:"grace_period_sec"`
		MaxHostCPUPercent *int              `json:"max_host_cpu_percent"`
		MaxHostRAMPercent *int              `json:"max_host_ram_percent"`
		MinFreeDiskMB     *int              `json:"min_free_disk_mb"`
		QuietHours        *types.QuietHours `json:"quiet_hours"`
		StorageMounts     map[string]string `json:"storage_mounts"`
		ServicePorts      map[string]int    `json:"service_ports"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}

	if body.MaxConcurrentJobs != nil && (*body.MaxConcurrentJobs < 1 || *body.MaxConcurrentJobs > 16) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "max_concurrent_jobs must be between 1 and 16"})
		return
	}
	if body.AutoStart != nil {
		c.mu.Lock()
		c.appCfg.Worker.AutoStart = *body.AutoStart
		_ = SaveAppConfig(c.opts.DataDir, c.appCfg)
		c.mu.Unlock()
	}

	c.workerOpMu.Lock()
	defer c.workerOpMu.Unlock()

	wDir := c.workerDir()
	cfg, err := worker.LoadConfig(wDir)
	if err != nil {
		// Allow saving auto_start alone before pairing without creating worker.json.
		hasWorkerField := body.OptedIn != nil ||
			body.MaxConcurrentJobs != nil ||
			body.AssumeIdle != nil ||
			body.IdleThresholdSec != nil ||
			body.CPUPercentCap != nil ||
			body.MemoryMBCap != nil ||
			body.GPUPolicy != nil ||
			body.DiskCacheQuotaMB != nil ||
			body.GracePeriodSec != nil ||
			body.MaxHostCPUPercent != nil ||
			body.MaxHostRAMPercent != nil ||
			body.MinFreeDiskMB != nil ||
			body.QuietHours != nil ||
			body.StorageMounts != nil ||
			body.ServicePorts != nil
		if !hasWorkerField {
			writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
			return
		}
		cfg = worker.DefaultConfig()
	}
	if body.OptedIn != nil {
		cfg.Consent.OptedIn = *body.OptedIn
	}
	if body.MaxConcurrentJobs != nil {
		cfg.Consent.MaxConcurrentJobs = *body.MaxConcurrentJobs
	}
	if body.AssumeIdle != nil {
		cfg.AssumeIdle = *body.AssumeIdle
	}
	if body.IdleThresholdSec != nil && *body.IdleThresholdSec > 0 {
		cfg.Consent.IdleThresholdSec = *body.IdleThresholdSec
	}
	if body.CPUPercentCap != nil && *body.CPUPercentCap > 0 && *body.CPUPercentCap <= 100 {
		cfg.Consent.CPUPercentCap = *body.CPUPercentCap
	}
	if body.MemoryMBCap != nil && *body.MemoryMBCap > 0 {
		cfg.Consent.MemoryMBCap = *body.MemoryMBCap
	}
	if body.GPUPolicy != nil && *body.GPUPolicy != "" {
		cfg.Consent.GPUPolicy = *body.GPUPolicy
	}
	if body.DiskCacheQuotaMB != nil && *body.DiskCacheQuotaMB > 0 {
		cfg.Consent.DiskCacheQuotaMB = *body.DiskCacheQuotaMB
	}
	if body.GracePeriodSec != nil && *body.GracePeriodSec > 0 {
		cfg.Consent.GracePeriodSec = *body.GracePeriodSec
	}
	if body.MaxHostCPUPercent != nil && *body.MaxHostCPUPercent >= 20 && *body.MaxHostCPUPercent <= 100 {
		cfg.Consent.MaxHostCPUPercent = *body.MaxHostCPUPercent
	}
	if body.MaxHostRAMPercent != nil && *body.MaxHostRAMPercent >= 20 && *body.MaxHostRAMPercent <= 100 {
		cfg.Consent.MaxHostRAMPercent = *body.MaxHostRAMPercent
	}
	if body.MinFreeDiskMB != nil && *body.MinFreeDiskMB >= 128 && *body.MinFreeDiskMB <= 1048576 {
		cfg.Consent.MinFreeDiskMB = *body.MinFreeDiskMB
	}
	if body.QuietHours != nil {
		cfg.Consent.QuietHours = *body.QuietHours
	}
	if body.StorageMounts != nil {
		cfg.StorageMounts = body.StorageMounts
	}
	if body.ServicePorts != nil {
		cfg.ServicePorts = body.ServicePorts
		// Keep services opt-in state explicitly matched to configured ports only when non-empty.
		enabled := map[string]bool{}
		for name := range body.ServicePorts {
			enabled[name] = true
		}
		cfg.Consent.ServicesEnabled = enabled
	}
	if err := worker.SaveConfig(wDir, cfg); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	c.mu.Lock()
	wasRunning := c.workerAg != nil
	c.mu.Unlock()
	if wasRunning && c.isWorkerPaired() {
		if err := c.stopWorkerLocked(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "saved, restart failed: " + err.Error()})
			return
		}
		if err := c.startWorkerLocked(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "saved, restart failed: " + err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleAutostartGet(w http.ResponseWriter, _ *http.Request) {
	st, err := autostart.Check("auto")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (c *Controller) handleAutostartEnable(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Method string `json:"method"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	st, err := autostart.Enable("", body.Method)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (c *Controller) handleAutostartDisable(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Method string `json:"method"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	st, err := autostart.Disable(body.Method)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (c *Controller) getUpdateState() UpdateState {
	c.updateMu.Lock()
	defer c.updateMu.Unlock()
	return c.updateState
}

func (c *Controller) setUpdateStage(stage, msg string) {
	c.updateMu.Lock()
	defer c.updateMu.Unlock()
	c.updateState.Status = stage
	c.updateState.Message = msg
	c.updateState.Error = ""
}

func isUpdateBusyStatus(status string) bool {
	switch status {
	case "checking", "downloading", "verifying", "applying", "restarting":
		return true
	default:
		return false
	}
}

func (c *Controller) checkForUpdates(ctx context.Context, silent bool) (UpdateState, error) {
	c.updateMu.Lock()
	if isUpdateBusyStatus(c.updateState.Status) {
		st := c.updateState
		c.updateMu.Unlock()
		return st, nil
	}
	prev := c.updateState
	c.updateState.Status = "checking"
	c.updateState.Message = "Checking GitHub Releases..."
	c.updateState.Error = ""
	c.updateMu.Unlock()

	check, err := c.opts.UpdateClient.CheckLatest(ctx, c.opts.Version)
	if err != nil {
		c.updateMu.Lock()
		c.updateState = prev
		if silent {
			c.updateState.Status = "offline"
			c.updateState.Message = "Could not reach GitHub Releases."
			c.updateState.Error = ""
		} else {
			c.updateState.Status = "error"
			c.updateState.Message = "Update check failed."
			c.updateState.Error = err.Error()
		}
		st := c.updateState
		c.updateMu.Unlock()
		return st, err
	}

	c.updateMu.Lock()
	c.lastCheck = check
	st := UpdateState{
		CurrentVersion:  check.CurrentVersion,
		LatestVersion:   check.LatestVersion,
		UpdateAvailable: check.UpdateAvailable,
		ReleaseURL:      check.ReleaseURL,
		ReleaseNotes:    check.ReleaseNotes,
		PublishedAt:     check.PublishedAt,
		AssetName:       check.AssetName,
		AssetSize:       check.AssetSize,
		ExecutablePath:  prev.ExecutablePath,
		CheckedAt:       check.CheckedAt.UTC().Format(time.RFC3339),
	}
	if check.UpdateAvailable {
		st.Status = "available"
		st.Message = fmt.Sprintf("Update %s is available.", check.LatestVersion)
	} else {
		st.Status = "up_to_date"
		st.Message = "Columbina is up to date."
	}
	c.updateState = st
	c.updateMu.Unlock()
	return st, nil
}

func (c *Controller) handleUpdateStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, c.getUpdateState())
}

func (c *Controller) handleUpdateCheck(w http.ResponseWriter, r *http.Request) {
	st, err := c.checkForUpdates(r.Context(), false)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error(), "update": st})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (c *Controller) handleUpdateApply(w http.ResponseWriter, r *http.Request) {
	c.updateMu.Lock()
	if isUpdateBusyStatus(c.updateState.Status) {
		c.updateMu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]string{"error": "an update operation is already in progress"})
		return
	}
	check := c.lastCheck
	c.updateMu.Unlock()

	if check == nil || !check.UpdateAvailable {
		if _, err := c.checkForUpdates(r.Context(), false); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		c.updateMu.Lock()
		check = c.lastCheck
		c.updateMu.Unlock()
	}
	if check == nil || !check.UpdateAvailable {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "no newer release is available"})
		return
	}

	exePath, err := autostart.ExecutablePath()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "cannot resolve running executable path: " + err.Error()})
		return
	}

	c.mu.Lock()
	baseCtx := c.appCtx
	cancel := c.appCancel
	c.mu.Unlock()
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	updCtx, updCancel := context.WithTimeout(baseCtx, 6*time.Minute)
	defer updCancel()

	c.setUpdateStage("downloading", "Downloading release binary and SHA256SUMS.txt...")
	backupPath, err := c.opts.UpdateClient.DownloadAndApply(updCtx, check, exePath, func(stage string) {
		switch stage {
		case "downloading":
			c.setUpdateStage("downloading", "Downloading release binary and SHA256SUMS.txt...")
		case "verifying":
			c.setUpdateStage("verifying", "Verifying SHA-256 digest and executable format...")
		case "applying":
			c.setUpdateStage("applying", "Backing up current binary and installing update...")
		}
	})
	if err != nil {
		c.updateMu.Lock()
		c.updateState.Status = "error"
		c.updateState.Message = "Update failed."
		c.updateState.Error = err.Error()
		c.updateMu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	c.updateMu.Lock()
	c.updateState.Status = "restarting"
	c.updateState.Message = fmt.Sprintf("Updated to %s. Restarting...", check.LatestVersion)
	c.updateState.Error = ""
	c.updateMu.Unlock()

	c.mu.Lock()
	c.restartExe = exePath
	c.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"restarting":     true,
		"target_version": check.LatestVersion,
		"backup_path":    backupPath,
	})
	if cancel != nil {
		go func() {
			time.Sleep(250 * time.Millisecond)
			cancel()
		}()
	}
}

func (c *Controller) handleCoordProxy(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	coord := c.coordSrv
	c.mu.Unlock()
	var target *url.URL
	if c.opts.CoordinatorAdminURL != "" {
		var err error
		target, err = parseCoordinatorAdminURL(c.opts.CoordinatorAdminURL)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "attached coordinator admin URL must be a loopback HTTP address"})
			return
		}
	} else if coord != nil {
		var err error
		target, err = url.Parse("http://" + coord.AdminAddr())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
	} else {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "coordinator is not running"})
		return
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	r.URL.Path = "/api/v1/" + r.PathValue("path")
	proxy.ServeHTTP(w, r)
}

func parseCoordinatorAdminURL(raw string) (*url.URL, error) {
	target, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	ip := net.ParseIP(target.Hostname())
	if target.Scheme != "http" || ip == nil || !ip.IsLoopback() || target.Port() == "" ||
		target.User != nil || (target.Path != "" && target.Path != "/") || target.RawQuery != "" || target.Fragment != "" {
		return nil, errors.New("coordinator admin URL must be an HTTP loopback address with a port")
	}
	return target, nil
}

func (c *Controller) attachedCoordinatorFingerprint(target *url.URL) string {
	client := &http.Client{Timeout: time.Second}
	resp, err := client.Get(target.JoinPath("api/v1/status").String())
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	var status struct {
		Fingerprint string `json:"ca_fingerprint"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&status); err != nil {
		return ""
	}
	return status.Fingerprint
}

func (c *Controller) handleQuit(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	c.mu.Lock()
	cancel := c.appCancel
	c.mu.Unlock()
	if cancel != nil {
		go func() {
			time.Sleep(100 * time.Millisecond)
			cancel()
		}()
	}
}

func localLANIPs() []string {
	var ips []string
	ifaces, err := net.InterfaceAddrs()
	if err != nil {
		return ips
	}
	for _, addr := range ifaces {
		var ip net.IP
		switch v := addr.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if ip == nil || ip.IsLoopback() || ip.To4() == nil {
			continue
		}
		ips = append(ips, ip.String())
	}
	return ips
}

func primaryLANIP(ips []string) string {
	conn, err := net.Dial("udp4", net.JoinHostPort("1.1.1.1", "53"))
	if err == nil {
		defer conn.Close()
		if local, ok := conn.LocalAddr().(*net.UDPAddr); ok && local.IP.To4() != nil {
			return selectPrimaryLANIP(ips, local.IP.To4().String())
		}
	}
	return selectPrimaryLANIP(ips, "")
}

func selectPrimaryLANIP(ips []string, routeSourceIP string) string {
	for _, ip := range ips {
		if ip == routeSourceIP {
			return ip
		}
	}
	if len(ips) > 0 {
		return ips[0]
	}
	return "127.0.0.1"
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
