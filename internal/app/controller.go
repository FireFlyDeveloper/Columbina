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
	"columbina/internal/worker"
)

// Options configures the unified Columbina Desktop App runtime.
type Options struct {
	DataDir    string
	ListenAddr string
	Version    string
	Minimized  bool
	NoBrowser  bool
}

// Controller manages the Desktop App HTTP server, in-process coordinator & worker lifecycles,
// Windows/Linux run-on-boot registration, and optional system tray icon.
type Controller struct {
	opts      Options
	mu        sync.Mutex
	appCfg    AppConfig
	coordSrv  *coordinator.Server
	workerAg  *worker.Agent
	workerCan context.CancelFunc
	workerDn  chan error
	workerIPC string
	httpSrv   *http.Server
	boundAddr string
	appCancel context.CancelFunc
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
	return &Controller{
		opts:   opts,
		appCfg: LoadAppConfig(opts.DataDir),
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
	c.mu.Lock()
	c.boundAddr = ln.Addr().String()
	appCtx, appCancel := context.WithCancel(ctx)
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

	// Auto-start Coordinator and/or Worker if opted into boot startup.
	c.mu.Lock()
	autoCoord := c.appCfg.Coordinator.AutoStart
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
	if runtime.GOOS == "windows" && !c.opts.NoBrowser {
		go func() {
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
	c.mu.Lock()
	if c.coordSrv != nil {
		c.mu.Unlock()
		return nil
	}
	cfg := c.appCfg.Coordinator
	c.mu.Unlock()

	srv, err := coordinator.New(coordinator.Config{
		DataDir:       c.coordDir(),
		MTLSListen:    cfg.MTLSListen,
		AdminListen:   cfg.AdminListen,
		SharedMounts:  cfg.SharedMounts,
		RetentionDays: cfg.RetentionDays,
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
		done <- err
		c.mu.Lock()
		if c.workerAg == ag {
			c.workerAg = nil
			c.workerCan = nil
			c.workerDn = nil
		}
		c.mu.Unlock()
	}()
	return nil
}

// StopWorker cleanly stops the embedded worker agent.
func (c *Controller) StopWorker() error {
	c.mu.Lock()
	cancel := c.workerCan
	done := c.workerDn
	c.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	if done != nil {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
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
		host := "127.0.0.1"
		if len(ips) > 0 {
			host = ips[0]
		}
		coordState["running"] = true
		coordState["mtls_addr"] = coord.MTLSAddr()
		coordState["admin_addr"] = coord.AdminAddr()
		coordState["mtls_url"] = fmt.Sprintf("https://%s:%s", host, port)
		coordState["ca_fingerprint"] = coord.CAFingerprint()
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

	writeJSON(w, http.StatusOK, map[string]any{
		"version":     c.opts.Version,
		"hostname":    hn,
		"os":          runtime.GOOS,
		"arch":        runtime.GOARCH,
		"lan_ips":     localLANIPs(),
		"data_dir":    c.opts.DataDir,
		"autostart":   as,
		"coordinator": coordState,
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
	if err := c.StartCoordinator(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleCoordStop(w http.ResponseWriter, _ *http.Request) {
	if err := c.StopCoordinator(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleCoordConfig(w http.ResponseWriter, r *http.Request) {
	var body CoordinatorAppConfig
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
	if body.SharedMounts == nil {
		body.SharedMounts = map[string]string{}
	}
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
		_ = c.StopCoordinator()
		if err := c.StartCoordinator(); err != nil {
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
	cfg := worker.DefaultConfig()
	if strings.TrimSpace(body.WorkerName) != "" {
		cfg.WorkerName = strings.TrimSpace(body.WorkerName)
	}
	paired, err := worker.Pair(r.Context(), body.CoordinatorURL, body.Token, body.CAFingerprint, c.workerDir(), cfg)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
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
	c.mu.Lock()
	ipcAddr := c.workerIPC
	running := c.workerAg != nil
	c.mu.Unlock()
	if running {
		_, _ = localipc.Send(r.Context(), ipcAddr, types.LocalIPCRequest{Action: "revoke", Reason: "desktop_app_revoke"})
		_ = c.StopWorker()
	}
	// Remove local pairing config & certs cleanly.
	wDir := c.workerDir()
	_ = os.Remove(filepath.Join(wDir, "worker.json"))
	_ = os.Remove(filepath.Join(wDir, "worker.crt"))
	_ = os.Remove(filepath.Join(wDir, "worker.key"))
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleWorkerConfig(w http.ResponseWriter, r *http.Request) {
	var body struct {
		AutoStart        *bool             `json:"auto_start"`
		OptedIn          *bool             `json:"opted_in"`
		AssumeIdle       *bool             `json:"assume_idle"`
		IdleThresholdSec *int              `json:"idle_threshold_sec"`
		CPUPercentCap    *int              `json:"cpu_percent_cap"`
		MemoryMBCap      *int              `json:"memory_mb_cap"`
		GPUPolicy        *types.GPUPolicy  `json:"gpu_policy"`
		DiskCacheQuotaMB *int              `json:"disk_cache_quota_mb"`
		GracePeriodSec   *int              `json:"grace_period_sec"`
		QuietHours       *types.QuietHours `json:"quiet_hours"`
		StorageMounts    map[string]string `json:"storage_mounts"`
		ServicePorts     map[string]int    `json:"service_ports"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}

	if body.AutoStart != nil {
		c.mu.Lock()
		c.appCfg.Worker.AutoStart = *body.AutoStart
		_ = SaveAppConfig(c.opts.DataDir, c.appCfg)
		c.mu.Unlock()
	}

	wDir := c.workerDir()
	cfg, err := worker.LoadConfig(wDir)
	if err != nil {
		// Allow saving auto_start even before pairing.
		if body.OptedIn == nil && body.CPUPercentCap == nil {
			writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
			return
		}
		cfg = worker.DefaultConfig()
	}
	if body.OptedIn != nil {
		cfg.Consent.OptedIn = *body.OptedIn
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
		_ = c.StopWorker()
		if err := c.StartWorker(); err != nil {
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

func (c *Controller) handleCoordProxy(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	coord := c.coordSrv
	c.mu.Unlock()
	if coord == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "coordinator is not running"})
		return
	}
	target, err := url.Parse("http://" + coord.AdminAddr())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	r.URL.Path = "/api/v1/" + r.PathValue("path")
	proxy.ServeHTTP(w, r)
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

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
