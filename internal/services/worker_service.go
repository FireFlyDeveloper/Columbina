package services

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"columbina/internal/types"
)

// WorkerServiceHost manages opt-in live service endpoints on a worker.
// Services are disabled by default and must be explicitly enabled by the device owner.
type WorkerServiceHost struct {
	lifecycleMu sync.Mutex
	mu          sync.Mutex
	workerID    string
	name           string
	port           int
	drainWindow    time.Duration
	enabled        bool
	draining       atomic.Bool
	inFlight       atomic.Int64
	srv            *http.Server
	ln             net.Listener
	serveDone      chan struct{}
	endpointURL    string
	running        bool
}

// NewWorkerServiceHost creates a named live service host. If enabled is false it does not listen.
func NewWorkerServiceHost(workerID, name string, port int, drainWindow time.Duration, enabled bool) *WorkerServiceHost {
	if drainWindow <= 0 {
		drainWindow = 5 * time.Second
	}
	return &WorkerServiceHost{
		workerID:    workerID,
		name:        name,
		port:        port,
		drainWindow: drainWindow,
		enabled:     enabled,
	}
}

// Start starts the HTTP listener only when explicitly enabled by the owner.
func (h *WorkerServiceHost) Start() error {
	h.lifecycleMu.Lock()
	defer h.lifecycleMu.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.enabled || h.running {
		return nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if h.draining.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "draining", "service": h.name})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "healthy", "service": h.name, "worker_id": h.workerID})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if h.draining.Load() {
			http.Error(w, "service draining due to owner activity", http.StatusServiceUnavailable)
			return
		}
		h.inFlight.Add(1)
		defer h.inFlight.Add(-1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"service":   h.name,
			"worker_id": h.workerID,
			"path":      r.URL.Path,
			"ok":        true,
		})
	})

	addr := fmt.Sprintf("127.0.0.1:%d", h.port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mux}
	serveDone := make(chan struct{})
	h.endpointURL = "http://" + ln.Addr().String()
	h.srv = srv
	h.ln = ln
	h.serveDone = serveDone
	h.running = true
	h.draining.Store(false)
	go func(s *http.Server, l net.Listener, done chan struct{}) {
		defer close(done)
		_ = s.Serve(l)
	}(srv, ln, serveDone)
	return nil
}

// MarkDraining immediately marks a running service as draining so new requests and health checks
// return 503 right away before blocking shutdown waits run.
func (h *WorkerServiceHost) MarkDraining() {
	h.mu.Lock()
	if h.running {
		h.draining.Store(true)
	}
	h.mu.Unlock()
}

// DrainHostsConcurrently marks every running host draining synchronously, then waits for all
// blocking drains/shutdowns in parallel so total latency is max rather than sum.
func DrainHostsConcurrently(hosts ...*WorkerServiceHost) {
	active := make([]*WorkerServiceHost, 0, len(hosts))
	for _, h := range hosts {
		if h == nil {
			continue
		}
		h.MarkDraining()
		active = append(active, h)
	}
	var wg sync.WaitGroup
	wg.Add(len(active))
	for _, h := range active {
		go func(host *WorkerServiceHost) {
			defer wg.Done()
			host.BeginDrain()
		}(h)
	}
	wg.Wait()
}

// BeginDrain marks the service draining immediately, waits up to drainWindow for in-flight requests,
// and shuts down the listener cleanly.
func (h *WorkerServiceHost) BeginDrain() {
	h.lifecycleMu.Lock()
	defer h.lifecycleMu.Unlock()
	h.mu.Lock()
	if !h.running {
		h.mu.Unlock()
		return
	}
	h.draining.Store(true)
	srv := h.srv
	ln := h.ln
	done := h.serveDone
	h.running = false
	h.ln = nil
	h.serveDone = nil
	h.mu.Unlock()

	deadline := time.Now().Add(h.drainWindow)
	for h.inFlight.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.drainWindow)
	defer cancel()
	_ = srv.Shutdown(ctx)
	// Ensure the listener is closed even if BeginDrain ran before Serve tracked it.
	if ln != nil {
		_ = ln.Close()
	}
	if done != nil {
		<-done
	}
}

// Registration returns the current heartbeat registration for this service.
func (h *WorkerServiceHost) Registration() types.ServiceRegistration {
	h.mu.Lock()
	defer h.mu.Unlock()
	status := "stopped"
	if h.running {
		if h.draining.Load() {
			status = "draining"
		} else {
			status = "healthy"
		}
	} else if h.draining.Load() {
		status = "draining"
	}
	return types.ServiceRegistration{
		Name:           h.name,
		WorkerID:       h.workerID,
		EnabledByOwner: h.enabled,
		EndpointURL:    h.endpointURL,
		HealthStatus:   status,
		DrainWindowSec: int(h.drainWindow.Seconds()),
	}
}
