package app

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestDesktopAppLifecycle(t *testing.T) {
	dir := t.TempDir()
	ctrl := NewController(Options{
		DataDir:    dir,
		ListenAddr: "127.0.0.1:0",
		Version:    "v0.3.0-test",
		NoBrowser:  true,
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
		"auto_start":     false,
		"mtls_listen":    "127.0.0.1:0",
		"admin_listen":   "127.0.0.1:0",
		"retention_days": 14,
	})
	postJSON(t, base+"/api/app/coordinator/start", nil)

	state := getJSON(t, base+"/api/app/state")
	coordMap := state["coordinator"].(map[string]any)
	if !coordMap["running"].(bool) {
		t.Fatalf("expected coordinator running, state=%+v", coordMap)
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

	// 4. Enable opt-in & start worker, then pause & resume.
	putJSON(t, base+"/api/app/worker/config", map[string]any{"opted_in": true, "assume_idle": true})
	postJSON(t, base+"/api/app/worker/start", nil)
	time.Sleep(300 * time.Millisecond)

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
