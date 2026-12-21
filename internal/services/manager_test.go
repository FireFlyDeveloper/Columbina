package services

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"columbina/internal/store"
	"columbina/internal/types"
)

func TestServiceBalancingDrainAndOutageWarnings(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now().UTC()

	for _, id := range []string{"wrk_a", "wrk_b"} {
		tok, _ := st.CreatePairingToken(id, time.Minute, now)
		_ = st.ConsumePairingTokenAndCreateWorker(tok.Token, &types.Worker{ID: id, Name: id, Hostname: id, OS: "linux", Arch: "amd64", CertSerial: "ser_" + id, CertPEM: "p"}, now)
	}

	hostA := NewWorkerServiceHost("wrk_a", "echo", 0, 2*time.Second, true)
	if err := hostA.Start(); err != nil {
		t.Fatal(err)
	}
	defer hostA.BeginDrain()

	// Register only Worker A -> single_replica_warning MUST be true!
	_ = st.UpdateWorkerHeartbeat("wrk_a", types.HeartbeatRequest{
		Status:   types.WorkerIdle,
		Services: []types.ServiceRegistration{hostA.Registration()},
	}, now)

	mgr := NewManager(st)
	if err := mgr.CheckAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	views, _ := mgr.ListViews()
	if len(views) != 1 || !views[0].SingleReplicaWarning || views[0].HealthyReplicas != 1 {
		t.Fatalf("expected single replica warning, got %+v", views)
	}

	// Register disabled Worker B service -> does NOT count as enabled/healthy.
	hostBDisabled := NewWorkerServiceHost("wrk_b", "echo", 0, 2*time.Second, false)
	if err := hostBDisabled.Start(); err != nil {
		t.Fatal(err)
	}
	if hostBDisabled.Registration().EndpointURL != "" {
		t.Fatal("disabled service must not start listening")
	}

	// Enable Worker B -> warning clears!
	hostB := NewWorkerServiceHost("wrk_b", "echo", 0, 2*time.Second, true)
	if err := hostB.Start(); err != nil {
		t.Fatal(err)
	}
	defer hostB.BeginDrain()
	_ = st.UpdateWorkerHeartbeat("wrk_b", types.HeartbeatRequest{
		Status:   types.WorkerIdle,
		Services: []types.ServiceRegistration{hostB.Registration()},
	}, now)
	_ = mgr.CheckAll(context.Background())
	views, _ = mgr.ListViews()
	if views[0].SingleReplicaWarning || views[0].HealthyReplicas != 2 {
		t.Fatalf("expected 2 healthy replicas without warning, got %+v", views)
	}

	// Drain A -> traffic routes cleanly to B with single-replica warning.
	hostA.BeginDrain()
	_ = st.UpdateWorkerHeartbeat("wrk_a", types.HeartbeatRequest{
		Status:   types.WorkerDraining,
		Services: []types.ServiceRegistration{hostA.Registration()},
	}, now)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/services/echo/ping", nil)
	mgr.ServeProxy(rec, req, "echo", "/services/echo")
	if rec.Code != http.StatusOK || rec.Header().Get("X-Columbina-Worker") != "wrk_b" {
		t.Fatalf("expected failover to wrk_b, code=%d worker=%s", rec.Code, rec.Header().Get("X-Columbina-Worker"))
	}

	// Drain B -> 503 with explicit outage warning!
	hostB.BeginDrain()
	_ = st.UpdateWorkerHeartbeat("wrk_b", types.HeartbeatRequest{
		Status:   types.WorkerDraining,
		Services: []types.ServiceRegistration{hostB.Registration()},
	}, now)
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/services/echo/ping", nil)
	mgr.ServeProxy(rec2, req2, "echo", "/services/echo")
	if rec2.Code != http.StatusServiceUnavailable || rec2.Header().Get("X-Columbina-Outage-Warning") == "" {
		t.Fatalf("expected 503 with outage warning, code=%d hdr=%q", rec2.Code, rec2.Header().Get("X-Columbina-Outage-Warning"))
	}
}

func TestWorkerServiceHostRapidStartDrainNoRace(t *testing.T) {
	host := NewWorkerServiceHost("wrk_race", "echo", 0, 2*time.Second, true)
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				_ = host.Registration()
			}
		}
	}()

	for i := 0; i < 40; i++ {
		if err := host.Start(); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("ephemeral iter %d Start: %v", i, err)
		}
		host.BeginDrain()
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		close(done)
		wg.Wait()
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	fixed := NewWorkerServiceHost("wrk_race_fixed", "echo", port, 2*time.Second, true)
	for i := 0; i < 15; i++ {
		if err := fixed.Start(); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("fixed port iter %d Start: %v", i, err)
		}
		fixed.BeginDrain()
	}

	close(done)
	wg.Wait()
}

func TestDrainHostsConcurrentlyMarksAllDrainingImmediatelyAndRunsInParallel(t *testing.T) {
	hostA := NewWorkerServiceHost("wrk_conc", "svcA", 0, 1*time.Second, true)
	hostB := NewWorkerServiceHost("wrk_conc", "svcB", 0, 1*time.Second, true)
	if err := hostA.Start(); err != nil {
		t.Fatal(err)
	}
	if err := hostB.Start(); err != nil {
		t.Fatal(err)
	}
	endpointB := hostB.Registration().EndpointURL

	// Block hostA with an in-flight request; hostB must still be marked draining immediately and shut down.
	hostA.inFlight.Add(1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		DrainHostsConcurrently(hostA, hostB)
	}()

	deadline := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(deadline) {
		if hostA.Registration().HealthStatus == "draining" && hostB.Registration().HealthStatus == "stopped" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := hostA.Registration().HealthStatus; got != "draining" {
		hostA.inFlight.Add(-1)
		<-done
		t.Fatalf("expected hostA draining while blocked, got %q", got)
	}
	if got := hostB.Registration().HealthStatus; got != "stopped" && got != "draining" {
		hostA.inFlight.Add(-1)
		<-done
		t.Fatalf("expected hostB already draining/stopped while hostA blocked, got %q", got)
	}
	if resp, err := http.Get(endpointB + "/healthz"); err == nil {
		code := resp.StatusCode
		resp.Body.Close()
		if code == http.StatusOK {
			hostA.inFlight.Add(-1)
			<-done
			t.Fatal("expected hostB /healthz to stop returning 200 OK while hostA is still draining")
		}
	}
	hostA.inFlight.Add(-1)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DrainHostsConcurrently to finish")
	}

	// Parallel timing check: both blocked for 150ms must finish together well under 2x (plus headroom).
	if err := hostA.Start(); err != nil {
		t.Fatal(err)
	}
	if err := hostB.Start(); err != nil {
		t.Fatal(err)
	}
	hostA.inFlight.Add(1)
	hostB.inFlight.Add(1)
	go func() {
		time.Sleep(150 * time.Millisecond)
		hostA.inFlight.Add(-1)
		hostB.inFlight.Add(-1)
	}()
	start := time.Now()
	DrainHostsConcurrently(hostA, hostB)
	elapsed := time.Since(start)
	if elapsed > 600*time.Millisecond {
		t.Fatalf("expected concurrent drain well below serial drainWindow, took %v", elapsed)
	}
}
