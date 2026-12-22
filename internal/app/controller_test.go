package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"columbina/internal/updater"
)

func TestWindowsTrayStartsWhenBrowserSuppressed(t *testing.T) {
	if !shouldStartTray("windows", Options{NoBrowser: true}) {
		t.Fatal("suppressing the browser must not suppress the Windows tray")
	}
	if shouldStartTray("windows", Options{NoTray: true}) {
		t.Fatal("explicit NoTray option should suppress the Windows tray")
	}
	if shouldStartTray("linux", Options{}) {
		t.Fatal("tray should not start on non-Windows platforms")
	}
}

func TestDesktopAppLifecycle(t *testing.T) {
	dir := t.TempDir()
	ctrl := NewController(Options{
		DataDir:    dir,
		ListenAddr: "127.0.0.1:0",
		Version:    "v0.3.0-test",
		NoBrowser:  true,
		NoTray:     true,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- ctrl.Run(ctx)
	}()

	var base string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if a := ctrl.Addr(); a != "" {
			base = "http://" + a
			if resp, err := http.Get(base + "/api/app/ping"); err == nil && resp.StatusCode == http.StatusOK {
				resp.Body.Close()
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	if base == "" {
		t.Fatal("desktop app failed to start")
	}

	// 1. Desktop HTML served.
	htmlResp, err := http.Get(base + "/")
	if err != nil {
		t.Fatal(err)
	}
	htmlBody, _ := io.ReadAll(htmlResp.Body)
	htmlResp.Body.Close()
	if htmlResp.StatusCode != http.StatusOK || !strings.Contains(string(htmlBody), "Columbina") {
		t.Fatalf("unexpected desktop HTML: code=%d", htmlResp.StatusCode)
	}

	// 2. Configure ephemeral coordinator ports and start coordinator.
	putJSON(t, base+"/api/app/coordinator/config", map[string]any{
		"auto_start":             false,
		"mtls_listen":            "127.0.0.1:0",
		"admin_listen":           "127.0.0.1:0",
		"retention_days":         14,
		"execution_policy":       "prefer_remote",
		"remote_fallback_sec":    12,
		"local_worker_enabled":   true,
		"local_worker_cpu_cap":   40,
		"local_worker_memory_mb": 1536,
	})
	postJSON(t, base+"/api/app/coordinator/start", nil)

	state := getJSON(t, base+"/api/app/state")
	coordMap := state["coordinator"].(map[string]any)
	if !coordMap["running"].(bool) {
		t.Fatalf("expected coordinator running, state=%+v", coordMap)
	}
	coordCfg := coordMap["config"].(map[string]any)
	if coordCfg["execution_policy"] != "prefer_remote" ||
		int(coordCfg["remote_fallback_sec"].(float64)) != 12 ||
		!coordCfg["local_worker_enabled"].(bool) ||
		int(coordCfg["local_worker_cpu_cap"].(float64)) != 40 ||
		int(coordCfg["local_worker_memory_mb"].(float64)) != 1536 {
		t.Fatalf("unexpected persisted coordinator routing config: %+v", coordCfg)
	}
	statusMap := getJSON(t, base+"/api/app/coord/status")
	if statusMap["execution_policy"] != "prefer_remote" ||
		int(statusMap["remote_fallback_sec"].(float64)) != 12 ||
		!statusMap["local_worker_enabled"].(bool) {
		t.Fatalf("unexpected coordinator status routing fields: %+v", statusMap)
	}
	mtlsURL := "https://" + coordMap["mtls_addr"].(string)
	caFP := coordMap["ca_fingerprint"].(string)

	// 3. Create pairing token through /api/app/coord proxy and pair worker.
	tokResp := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "gui-worker", "ttl_minutes": 5})
	token := tokResp["token"].(string)
	postJSON(t, base+"/api/app/worker/pair", map[string]any{
		"coordinator_url": mtlsURL,
		"token":           token,
		"worker_name":     "gui-worker",
		"ca_fingerprint":  caFP,
	})

	// Invalid slot counts must be rejected by the public desktop API, not silently clamped.
	for _, slots := range []int{0, 17} {
		body, err := json.Marshal(map[string]any{"max_concurrent_jobs": slots})
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPut, base+"/api/app/worker/config", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("max_concurrent_jobs=%d returned HTTP %d, want %d", slots, resp.StatusCode, http.StatusBadRequest)
		}
	}

	// 4. Enable opt-in & start worker, then pause & resume.
	putJSON(t, base+"/api/app/worker/config", map[string]any{
		"opted_in":             true,
		"max_concurrent_jobs":  3,
		"assume_idle":          true,
		"max_host_cpu_percent": 85,
		"max_host_ram_percent": 88,
		"min_free_disk_mb":     1024,
	})
	postJSON(t, base+"/api/app/worker/start", nil)
	time.Sleep(300 * time.Millisecond)

	stateCheck := getJSON(t, base+"/api/app/state")
	wCheck := stateCheck["worker"].(map[string]any)
	wConsent := wCheck["config"].(map[string]any)["consent"].(map[string]any)
	if int(wConsent["max_concurrent_jobs"].(float64)) != 3 ||
		int(wConsent["max_host_cpu_percent"].(float64)) != 85 ||
		int(wConsent["max_host_ram_percent"].(float64)) != 88 ||
		int(wConsent["min_free_disk_mb"].(float64)) != 1024 {
		t.Fatalf("unexpected persisted worker pressure limits: %+v", wConsent)
	}
	wCaps := wCheck["capabilities"].(map[string]any)
	if sampled, _ := wCaps["live_resources_sampled"].(bool); !sampled {
		t.Fatalf("expected live_resources_sampled=true in capabilities, got %+v", wCaps)
	}
	if _, ok := wCaps["available_ram_mb"]; !ok {
		t.Fatalf("expected available_ram_mb in capabilities, got %+v", wCaps)
	}

	postJSON(t, base+"/api/app/worker/pause", nil)
	stateAfterPause := getJSON(t, base+"/api/app/state")
	wMap := stateAfterPause["worker"].(map[string]any)
	live := wMap["live_status"].(map[string]any)
	if !live["paused"].(bool) {
		t.Fatalf("expected worker paused, got %+v", live)
	}
	postJSON(t, base+"/api/app/worker/resume", nil)
	stateAfterResume := getJSON(t, base+"/api/app/state")
	live2 := stateAfterResume["worker"].(map[string]any)["live_status"].(map[string]any)
	if live2["paused"].(bool) {
		t.Fatalf("expected worker resumed, got %+v", live2)
	}

	// 5. Clean quit.
	postJSON(t, base+"/api/app/quit", nil)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("controller returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("controller did not exit after /api/app/quit")
	}
}

func TestUnpairedOptInDoesNotMarkWorkerPaired(t *testing.T) {
	dir := t.TempDir()
	ctrl := NewController(Options{
		DataDir:    dir,
		ListenAddr: "127.0.0.1:0",
		Version:    "v0.5.1-test",
		NoBrowser:  true,
		NoTray:     true,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- ctrl.Run(ctx)
	}()

	var base string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if a := ctrl.Addr(); a != "" {
			base = "http://" + a
			if resp, err := http.Get(base + "/api/app/ping"); err == nil && resp.StatusCode == http.StatusOK {
				resp.Body.Close()
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	if base == "" {
		t.Fatal("desktop app failed to start")
	}

	// Saving opt-in before pairing writes consent preferences but must not mark the worker paired.
	putJSON(t, base+"/api/app/worker/config", map[string]any{"opted_in": true})

	state := getJSON(t, base+"/api/app/state")
	wMap := state["worker"].(map[string]any)
	if wMap["paired"].(bool) {
		t.Fatalf("expected unpaired worker after opt-in before pairing, got %+v", wMap)
	}

	resp, err := http.Post(base+"/api/app/worker/start", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST /api/app/worker/start: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(raw), "not paired") {
		t.Fatalf("expected 400 not paired, got status=%d body=%s", resp.StatusCode, string(raw))
	}

	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func startTestController(t *testing.T, ver string) (*Controller, string, chan error) {
	t.Helper()
	ctrl := NewController(Options{
		DataDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		Version:    ver,
		NoBrowser:  true,
		NoTray:     true,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ctrl.Run(ctx) }()
	t.Cleanup(cancel)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if a := ctrl.Addr(); a != "" {
			base := "http://" + a
			if resp, err := http.Get(base + "/api/app/ping"); err == nil && resp.StatusCode == http.StatusOK {
				resp.Body.Close()
				return ctrl, base, done
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("desktop app failed to start")
	return nil, "", done
}

func TestRevokeStoppedAndUnreachableCoordinator(t *testing.T) {
	ctrl, base, done := startTestController(t, "v0.8.2-test")
	putJSON(t, base+"/api/app/coordinator/config", map[string]any{
		"mtls_listen":          "127.0.0.1:0",
		"admin_listen":         "127.0.0.1:0",
		"retention_days":       14,
		"local_worker_enabled": false,
	})
	postJSON(t, base+"/api/app/coordinator/start", nil)
	state := getJSON(t, base+"/api/app/state")
	coordMap := state["coordinator"].(map[string]any)
	mtlsURL := "https://" + coordMap["mtls_addr"].(string)
	caFP := coordMap["ca_fingerprint"].(string)

	// Pair worker 1, keep it STOPPED, revoke -> must revoke on Coordinator DB.
	tok1 := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "stopped-w", "ttl_minutes": 5})["token"].(string)
	paired1 := postJSON(t, base+"/api/app/worker/pair", map[string]any{
		"coordinator_url": mtlsURL,
		"token":           tok1,
		"worker_name":     "stopped-w",
		"ca_fingerprint":  caFP,
	})
	w1ID := paired1["worker_id"].(string)
	revResp := postJSON(t, base+"/api/app/worker/revoke", map[string]any{"force_local": false})
	if revResp["coordinator_revoked"] != true {
		t.Fatalf("expected coordinator_revoked=true for stopped worker, got %+v", revResp)
	}
	ws := getJSON(t, base+"/api/app/coord/workers")["workers"].([]any)
	foundRevoked := false
	for _, item := range ws {
		wm := item.(map[string]any)
		if wm["id"] == w1ID && wm["status"] == "revoked" {
			foundRevoked = true
		}
	}
	if !foundRevoked {
		t.Fatalf("expected worker %s marked revoked on coordinator, got %+v", w1ID, ws)
	}

	// Pair worker 2, stop coordinator, attempt revoke without force_local -> 502 and creds kept.
	tok2 := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "offline-w", "ttl_minutes": 5})["token"].(string)
	postJSON(t, base+"/api/app/worker/pair", map[string]any{
		"coordinator_url": mtlsURL,
		"token":           tok2,
		"worker_name":     "offline-w",
		"ca_fingerprint":  caFP,
	})
	postJSON(t, base+"/api/app/coordinator/stop", nil)

	resp, err := http.Post(base+"/api/app/worker/revoke", "application/json", strings.NewReader(`{"force_local":false}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 when coordinator unreachable and force_local=false, got %d", resp.StatusCode)
	}
	if _, err := os.Stat(filepath.Join(ctrl.workerDir(), "worker.json")); err != nil {
		t.Fatalf("expected local worker.json preserved when revoke unconfirmed, err=%v", err)
	}

	// Now explicit force_local=true removes local files and reports coordinator_revoked=false.
	forced := postJSON(t, base+"/api/app/worker/revoke", map[string]any{"force_local": true})
	if forced["coordinator_revoked"] != false || forced["local_removed"] != true {
		t.Fatalf("unexpected force_local revoke response: %+v", forced)
	}
	if _, err := os.Stat(filepath.Join(ctrl.workerDir(), "worker.json")); !os.IsNotExist(err) {
		t.Fatalf("expected worker.json removed after force_local, err=%v", err)
	}

	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func TestWorkerConfigSaveRestartNoRace(t *testing.T) {
	_, base, done := startTestController(t, "v0.8.2-test")
	putJSON(t, base+"/api/app/coordinator/config", map[string]any{
		"mtls_listen":          "127.0.0.1:0",
		"admin_listen":         "127.0.0.1:0",
		"retention_days":       14,
		"local_worker_enabled": false,
	})
	postJSON(t, base+"/api/app/coordinator/start", nil)
	coordMap := getJSON(t, base+"/api/app/state")["coordinator"].(map[string]any)
	tok := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "race-w", "ttl_minutes": 5})["token"].(string)
	postJSON(t, base+"/api/app/worker/pair", map[string]any{
		"coordinator_url": "https://" + coordMap["mtls_addr"].(string),
		"token":           tok,
		"worker_name":     "race-w",
		"ca_fingerprint":  coordMap["ca_fingerprint"].(string),
	})
	postJSON(t, base+"/api/app/worker/start", nil)

	for i := 0; i < 8; i++ {
		putJSON(t, base+"/api/app/worker/config", map[string]any{
			"opted_in":           true,
			"assume_idle":        true,
			"idle_threshold_sec": 10 + i,
		})
		st := getJSON(t, base+"/api/app/state")
		if !st["worker"].(map[string]any)["running"].(bool) {
			t.Fatalf("worker stopped unexpectedly after config save iteration %d", i)
		}
	}

	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func TestDesktopAppUpdateCheckAndState(t *testing.T) {
	assetName, err := updater.ExpectedAssetName(runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatal(err)
	}
	newBin := append([]byte{0x7f, 'E', 'L', 'F'}, []byte("columbina-v0.9.0")...)
	if runtime.GOOS == "windows" {
		newBin = append([]byte("MZ\x90\x00"), []byte("columbina-v0.9.0")...)
	}
	sum := sha256.Sum256(newBin)
	sums := fmt.Sprintf("%s  %s\n", hex.EncodeToString(sum[:]), assetName)

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/" + updater.DefaultRepo + "/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name":     "v0.9.0",
				"html_url":     srvURL + "/releases/v0.9.0",
				"body":         "Self-update test release.",
				"published_at": "2026-12-20T16:00:00Z",
				"assets": []map[string]any{
					{"name": assetName, "size": len(newBin), "browser_download_url": srvURL + "/dl/" + assetName},
					{"name": "SHA256SUMS.txt", "size": len(sums), "browser_download_url": srvURL + "/dl/SHA256SUMS.txt"},
				},
			})
		case "/dl/SHA256SUMS.txt":
			_, _ = w.Write([]byte(sums))
		case "/dl/" + assetName:
			_, _ = w.Write(newBin)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	dir := t.TempDir()
	ctrl := NewController(Options{
		DataDir:    dir,
		ListenAddr: "127.0.0.1:0",
		Version:    "v0.5.2",
		NoBrowser:  true,
		NoTray:     true,
		UpdateClient: &updater.GitHubClient{
			APIBase:           srv.URL,
			AllowInsecureHTTP: true,
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- ctrl.Run(ctx)
	}()

	var base string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if a := ctrl.Addr(); a != "" {
			base = "http://" + a
			if resp, err := http.Get(base + "/api/app/ping"); err == nil && resp.StatusCode == http.StatusOK {
				resp.Body.Close()
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	if base == "" {
		t.Fatal("desktop app failed to start")
	}

	upd := postJSON(t, base+"/api/app/update/check", nil)
	if upd["status"] != "available" || upd["latest_version"] != "v0.9.0" || !upd["update_available"].(bool) {
		t.Fatalf("unexpected update check response: %+v", upd)
	}

	st := getJSON(t, base+"/api/app/update/status")
	if st["latest_version"] != "v0.9.0" || st["asset_name"] != assetName {
		t.Fatalf("unexpected update status: %+v", st)
	}

	appState := getJSON(t, base+"/api/app/state")
	stateUpd := appState["update"].(map[string]any)
	if !stateUpd["update_available"].(bool) || stateUpd["current_version"] != "v0.5.2" {
		t.Fatalf("unexpected state update block: %+v", stateUpd)
	}

	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func TestPairPreservesPreSavedWorkerPreferences(t *testing.T) {
	_, base, done := startTestController(t, "v0.9.1-test")
	putJSON(t, base+"/api/app/coordinator/config", map[string]any{
		"mtls_listen":          "127.0.0.1:0",
		"admin_listen":         "127.0.0.1:0",
		"retention_days":       14,
		"local_worker_enabled": false,
	})
	postJSON(t, base+"/api/app/coordinator/start", nil)
	coordMap := getJSON(t, base+"/api/app/state")["coordinator"].(map[string]any)

	// Save owner consent and caps BEFORE pairing.
	putJSON(t, base+"/api/app/worker/config", map[string]any{
		"opted_in":             true,
		"cpu_percent_cap":      35,
		"max_host_cpu_percent": 80,
		"min_free_disk_mb":     1024,
	})

	tok := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "presave-w", "ttl_minutes": 5})["token"].(string)
	postJSON(t, base+"/api/app/worker/pair", map[string]any{
		"coordinator_url": "https://" + coordMap["mtls_addr"].(string),
		"token":           tok,
		"worker_name":     "presave-w",
		"ca_fingerprint":  coordMap["ca_fingerprint"].(string),
	})

	st := getJSON(t, base+"/api/app/state")
	wMap := st["worker"].(map[string]any)
	if !wMap["paired"].(bool) {
		t.Fatalf("expected worker paired, got %+v", wMap)
	}
	con := wMap["config"].(map[string]any)["consent"].(map[string]any)
	if !con["opted_in"].(bool) ||
		int(con["cpu_percent_cap"].(float64)) != 35 ||
		int(con["max_host_cpu_percent"].(float64)) != 80 ||
		int(con["min_free_disk_mb"].(float64)) != 1024 {
		t.Fatalf("expected pre-saved preferences preserved after pairing, got %+v", con)
	}

	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func TestStopWorkerReturnsTimeoutError(t *testing.T) {
	ctrl := NewController(Options{
		DataDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		Version:    "v0.9.1-test",
		NoBrowser:  true,
	})
	ctrl.stopTimeout = 50 * time.Millisecond
	ctrl.workerCan = func() {} // never closes done
	ctrl.workerDn = make(chan error, 1)

	err := ctrl.StopWorker()
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error from StopWorker, got %v", err)
	}
}

func TestPrePairingNonOptInSettingsPersisted(t *testing.T) {
	ctrl, base, done := startTestController(t, "v0.9.2-test")
	putJSON(t, base+"/api/app/coordinator/config", map[string]any{
		"mtls_listen":          "127.0.0.1:0",
		"admin_listen":         "127.0.0.1:0",
		"retention_days":       14,
		"local_worker_enabled": false,
	})
	postJSON(t, base+"/api/app/coordinator/start", nil)
	coordMap := getJSON(t, base+"/api/app/state")["coordinator"].(map[string]any)

	// Save ONLY non-opted_in / non-cpu_percent_cap settings before pairing.
	putJSON(t, base+"/api/app/worker/config", map[string]any{
		"memory_mb_cap":        3072,
		"max_host_ram_percent": 77,
		"storage_mounts":       map[string]string{"media": "/tmp/media"},
		"quiet_hours": map[string]any{
			"enabled": true,
			"start":   "09:00",
			"end":     "17:00",
		},
	})
	if _, err := os.Stat(filepath.Join(ctrl.workerDir(), "worker.json")); err != nil {
		t.Fatalf("expected worker.json created for pre-pairing settings, err=%v", err)
	}
	stBefore := getJSON(t, base+"/api/app/state")["worker"].(map[string]any)
	if stBefore["paired"].(bool) {
		t.Fatalf("expected worker still unpaired before token exchange, got %+v", stBefore)
	}

	tok := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "pre-nonopt", "ttl_minutes": 5})["token"].(string)
	postJSON(t, base+"/api/app/worker/pair", map[string]any{
		"coordinator_url": "https://" + coordMap["mtls_addr"].(string),
		"token":           tok,
		"worker_name":     "pre-nonopt",
		"ca_fingerprint":  coordMap["ca_fingerprint"].(string),
	})

	wCfg := getJSON(t, base+"/api/app/state")["worker"].(map[string]any)["config"].(map[string]any)
	con := wCfg["consent"].(map[string]any)
	if int(con["memory_mb_cap"].(float64)) != 3072 || int(con["max_host_ram_percent"].(float64)) != 77 {
		t.Fatalf("expected memory/ram caps preserved after pairing, got %+v", con)
	}
	mounts := wCfg["storage_mounts"].(map[string]any)
	if mounts["media"] != "/tmp/media" {
		t.Fatalf("expected storage_mounts preserved after pairing, got %+v", mounts)
	}
	qh := con["quiet_hours"].(map[string]any)
	if !qh["enabled"].(bool) || qh["start"] != "09:00" || qh["end"] != "17:00" {
		t.Fatalf("expected quiet_hours preserved after pairing, got %+v", qh)
	}

	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func TestConcurrentPairAndConfigSaveSerialized(t *testing.T) {
	ctrl, base, done := startTestController(t, "v0.9.2-test")
	putJSON(t, base+"/api/app/coordinator/config", map[string]any{
		"mtls_listen":          "127.0.0.1:0",
		"admin_listen":         "127.0.0.1:0",
		"retention_days":       14,
		"local_worker_enabled": false,
	})
	postJSON(t, base+"/api/app/coordinator/start", nil)
	coordMap := getJSON(t, base+"/api/app/state")["coordinator"].(map[string]any)
	tok := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "conc-w", "ttl_minutes": 5})["token"].(string)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		postJSON(t, base+"/api/app/worker/pair", map[string]any{
			"coordinator_url": "https://" + coordMap["mtls_addr"].(string),
			"token":           tok,
			"worker_name":     "conc-w",
			"ca_fingerprint":  coordMap["ca_fingerprint"].(string),
		})
	}()
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			b, _ := json.Marshal(map[string]any{
				"opted_in":        true,
				"cpu_percent_cap": 30 + i,
			})
			req, _ := http.NewRequest(http.MethodPut, base+"/api/app/worker/config", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				resp.Body.Close()
			}
		}(i)
	}
	wg.Wait()

	raw, err := os.ReadFile(filepath.Join(ctrl.workerDir(), "worker.json"))
	if err != nil {
		t.Fatalf("read worker.json: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("worker.json corrupted: %v", err)
	}
	if parsed["worker_id"] == "" || parsed["client_cert_path"] == "" || parsed["client_key_path"] == "" {
		t.Fatalf("expected valid pairing credentials preserved under concurrency, got %+v", parsed)
	}

	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func TestRePairRunningWorkerSwitchesActiveIdentity(t *testing.T) {
	_, base, done := startTestController(t, "v0.9.3-test")
	putJSON(t, base+"/api/app/coordinator/config", map[string]any{
		"mtls_listen":          "127.0.0.1:0",
		"admin_listen":         "127.0.0.1:0",
		"retention_days":       14,
		"local_worker_enabled": false,
	})
	postJSON(t, base+"/api/app/coordinator/start", nil)
	coordMap := getJSON(t, base+"/api/app/state")["coordinator"].(map[string]any)
	mtlsURL := "https://" + coordMap["mtls_addr"].(string)
	caFP := coordMap["ca_fingerprint"].(string)

	// Pair worker 1, opt in, and start running.
	tok1 := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "w1", "ttl_minutes": 5})["token"].(string)
	p1 := postJSON(t, base+"/api/app/worker/pair", map[string]any{
		"coordinator_url": mtlsURL,
		"token":           tok1,
		"worker_name":     "w1",
		"ca_fingerprint":  caFP,
	})
	w1ID := p1["worker_id"].(string)
	putJSON(t, base+"/api/app/worker/config", map[string]any{"opted_in": true, "assume_idle": true})
	postJSON(t, base+"/api/app/worker/start", nil)

	// Re-pair while worker 1 is actively running.
	tok2 := postJSON(t, base+"/api/app/coord/pairing/tokens", map[string]any{"label": "w2", "ttl_minutes": 5})["token"].(string)
	p2 := postJSON(t, base+"/api/app/worker/pair", map[string]any{
		"coordinator_url": mtlsURL,
		"token":           tok2,
		"worker_name":     "w2",
		"ca_fingerprint":  caFP,
	})
	w2ID := p2["worker_id"].(string)
	if w2ID == "" || w2ID == w1ID {
		t.Fatalf("expected distinct worker IDs after re-pair, w1=%q w2=%q", w1ID, w2ID)
	}

	deadline := time.Now().Add(5 * time.Second)
	var liveID string
	var seenHeartbeat bool
	for time.Now().Before(deadline) {
		st := getJSON(t, base+"/api/app/state")["worker"].(map[string]any)
		if st["running"].(bool) {
			cfg := st["config"].(map[string]any)
			liveID, _ = cfg["worker_id"].(string)
		}
		ws := getJSON(t, base+"/api/app/coord/workers")["workers"].([]any)
		for _, item := range ws {
			wm := item.(map[string]any)
			if wm["id"] == w2ID && wm["last_seen_at"] != nil && wm["last_seen_at"] != "" {
				seenHeartbeat = true
				break
			}
		}
		if liveID == w2ID && seenHeartbeat {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if liveID != w2ID || !seenHeartbeat {
		t.Fatalf("expected running worker restarted onto new identity w2=%s with heartbeat, liveID=%s seenHeartbeat=%v", w2ID, liveID, seenHeartbeat)
	}

	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func TestConcurrentCoordinatorStartStopConfigSerialized(t *testing.T) {
	_, base, done := startTestController(t, "v0.9.3-test")
	putJSON(t, base+"/api/app/coordinator/config", map[string]any{
		"mtls_listen":          "127.0.0.1:0",
		"admin_listen":         "127.0.0.1:0",
		"retention_days":       14,
		"local_worker_enabled": false,
	})

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			resp, err := http.Post(base+"/api/app/coordinator/start", "application/json", strings.NewReader(`{}`))
			if err == nil {
				resp.Body.Close()
			}
		}()
		go func() {
			defer wg.Done()
			resp, err := http.Post(base+"/api/app/coordinator/stop", "application/json", strings.NewReader(`{}`))
			if err == nil {
				resp.Body.Close()
			}
		}()
		go func(i int) {
			defer wg.Done()
			b, _ := json.Marshal(map[string]any{
				"mtls_listen":          "127.0.0.1:0",
				"admin_listen":         "127.0.0.1:0",
				"retention_days":       14 + (i % 5),
				"local_worker_enabled": false,
			})
			req, _ := http.NewRequest(http.MethodPut, base+"/api/app/coordinator/config", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				resp.Body.Close()
			}
		}(i)
	}
	wg.Wait()

	// Ensure final clean start and shutdown.
	postJSON(t, base+"/api/app/coordinator/start", nil)
	st := getJSON(t, base+"/api/app/state")["coordinator"].(map[string]any)
	if !st["running"].(bool) {
		t.Fatalf("expected coordinator cleanly running after concurrent ops, got %+v", st)
	}
	postJSON(t, base+"/api/app/quit", nil)
	<-done
}

func getJSON(t *testing.T, url string) map[string]any {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
	return out
}

func postJSON(t *testing.T, url string, body any) map[string]any {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		reader = bytes.NewReader(b)
	} else {
		reader = strings.NewReader(`{}`)
	}
	resp, err := http.Post(url, "application/json", reader)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		t.Fatalf("POST %s status=%d body=%s", url, resp.StatusCode, string(raw))
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return out
}

func putJSON(t *testing.T, url string, body any) {
	t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPut, url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("PUT %s status=%d body=%s", url, resp.StatusCode, string(raw))
	}
}

func TestCoordinatorAttachProxiesDashboardRequestsAndReportsAttachedState(t *testing.T) {
	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/status" {
			http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"project":"Columbina","workers_total":2,"ca_fingerprint":"test-fingerprint"}`)
	}))
	defer admin.Close()

	ctrl := NewController(Options{DataDir: t.TempDir(), CoordinatorAdminURL: admin.URL, CoordinatorMTLSURL: "https://192.0.2.99:8443"})
	handler := ctrl.Handler()

	proxyReq := httptest.NewRequest(http.MethodGet, "/api/app/coord/status?view=fleet", nil)
	proxyRec := httptest.NewRecorder()
	handler.ServeHTTP(proxyRec, proxyReq)
	if proxyRec.Code != http.StatusOK || !strings.Contains(proxyRec.Body.String(), `"workers_total":2`) {
		t.Fatalf("attached coordinator proxy returned code=%d body=%s", proxyRec.Code, proxyRec.Body.String())
	}

	stateReq := httptest.NewRequest(http.MethodGet, "/api/app/state", nil)
	stateRec := httptest.NewRecorder()
	handler.ServeHTTP(stateRec, stateReq)
	var state map[string]any
	if err := json.Unmarshal(stateRec.Body.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	coord := state["coordinator"].(map[string]any)
	if coord["running"] != true || coord["attached"] != true || coord["admin_addr"] != strings.TrimPrefix(admin.URL, "http://") ||
		coord["mtls_url"] != "https://192.0.2.99:8443" || coord["ca_fingerprint"] != "test-fingerprint" {
		t.Fatalf("unexpected attached coordinator state: %+v", coord)
	}

	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/api/app/coordinator/start"},
		{http.MethodPost, "/api/app/coordinator/stop"},
		{http.MethodPut, "/api/app/coordinator/config"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict {
			t.Errorf("%s %s returned HTTP %d, want %d", tc.method, tc.path, rec.Code, http.StatusConflict)
		}
	}
}

func TestCoordinatorAttachRejectsNonLoopbackAdminURL(t *testing.T) {
	ctrl := NewController(Options{DataDir: t.TempDir(), CoordinatorAdminURL: "http://192.0.2.99:8080"})
	req := httptest.NewRequest(http.MethodGet, "/api/app/coord/status", nil)
	rec := httptest.NewRecorder()
	ctrl.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("non-loopback attached coordinator URL returned HTTP %d, want %d", rec.Code, http.StatusBadRequest)
	}
}
