package services

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"columbina/internal/store"
	"columbina/internal/types"
)

// Manager performs active health checks, computes single-replica outage warnings,
// and routes live service requests only to healthy, opted-in, non-draining worker replicas.
type Manager struct {
	store      *store.Store
	httpClient *http.Client
	rrMu       sync.Mutex
	rrCounter  map[string]*atomic.Uint64
	warnedMu   sync.Mutex
	lastWarn   map[string]int
}

// NewManager constructs a coordinator-side live service balancer.
func NewManager(st *store.Store) *Manager {
	return &Manager{
		store:      st,
		httpClient: &http.Client{Timeout: 2 * time.Second},
		rrCounter:  make(map[string]*atomic.Uint64),
		lastWarn:   make(map[string]int),
	}
}

// CheckAll runs active /healthz checks against every owner-enabled replica.
func (m *Manager) CheckAll(ctx context.Context) error {
	svcs, err := m.store.ListServices()
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	for _, s := range svcs {
		if !s.EnabledByOwner {
			continue
		}
		if s.HealthStatus == "draining" {
			// Respect worker draining state so new traffic stops immediately.
			continue
		}
		healthURL := strings.TrimRight(s.EndpointURL, "/") + "/healthz"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
		if err != nil {
			_ = m.store.UpdateServiceHealth(s.Name, s.WorkerID, "unhealthy", now)
			continue
		}
		resp, err := m.httpClient.Do(req)
		if err != nil {
			_ = m.store.UpdateServiceHealth(s.Name, s.WorkerID, "unhealthy", now)
			continue
		}
		_ = resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusOK:
			_ = m.store.UpdateServiceHealth(s.Name, s.WorkerID, "healthy", now)
		case http.StatusServiceUnavailable:
			_ = m.store.UpdateServiceHealth(s.Name, s.WorkerID, "draining", now)
		default:
			_ = m.store.UpdateServiceHealth(s.Name, s.WorkerID, "unhealthy", now)
		}
	}
	m.emitSingleReplicaWarnings()
	return nil
}

func (m *Manager) emitSingleReplicaWarnings() {
	views, err := m.ListViews()
	if err != nil {
		return
	}
	for _, v := range views {
		if v.SingleReplicaWarning {
			m.warnedMu.Lock()
			prev, seen := m.lastWarn[v.Name]
			if !seen || prev != v.HealthyReplicas {
				m.lastWarn[v.Name] = v.HealthyReplicas
				log.Printf("WARNING: %s", v.WarningMessage)
			}
			m.warnedMu.Unlock()
		} else {
			m.warnedMu.Lock()
			delete(m.lastWarn, v.Name)
			m.warnedMu.Unlock()
		}
	}
}

// ListViews aggregates service replicas by name and surfaces explicit single-replica outage warnings.
func (m *Manager) ListViews() ([]types.ServiceView, error) {
	svcs, err := m.store.ListServices()
	if err != nil {
		return nil, err
	}
	grouped := map[string]*types.ServiceView{}
	for _, s := range svcs {
		v, ok := grouped[s.Name]
		if !ok {
			v = &types.ServiceView{Name: s.Name}
			grouped[s.Name] = v
		}
		v.Replicas = append(v.Replicas, s)
		if s.EnabledByOwner {
			v.EnabledReplicas++
			switch s.HealthStatus {
			case "healthy":
				v.HealthyReplicas++
			case "draining":
				v.DrainingReplicas++
			}
		}
	}
	out := make([]types.ServiceView, 0, len(grouped))
	for _, v := range grouped {
		if v.EnabledReplicas > 0 && v.HealthyReplicas <= 1 {
			v.SingleReplicaWarning = true
			if v.HealthyReplicas == 0 {
				v.WarningMessage = fmt.Sprintf("service %q has 0 healthy replicas — live requests will fail until an opted-in worker becomes healthy", v.Name)
			} else {
				v.WarningMessage = fmt.Sprintf("service %q has only 1 healthy replica — owner return or disconnect will cause an outage; Columbina does not promise seamless failover", v.Name)
			}
		}
		out = append(out, *v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// ServeProxy routes live HTTP requests for serviceName across healthy opted-in replicas.
// Returns 503 with an explicit outage warning header/body when no healthy replica exists.
func (m *Manager) ServeProxy(w http.ResponseWriter, r *http.Request, serviceName, stripPrefix string) {
	svcs, err := m.store.ListServices()
	if err != nil {
		http.Error(w, "service lookup error", http.StatusInternalServerError)
		return
	}
	healthy := make([]types.ServiceRegistration, 0)
	for _, s := range svcs {
		if s.Name == serviceName && s.EnabledByOwner && s.HealthStatus == "healthy" {
			healthy = append(healthy, s)
		}
	}
	if len(healthy) == 0 {
		msg := fmt.Sprintf("service %q has no healthy opted-in replicas; requests fail rather than claiming seamless failover", serviceName)
		w.Header().Set("X-Columbina-Outage-Warning", msg)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error":                  "no_healthy_replicas",
			"service":                serviceName,
			"single_replica_warning": true,
			"message":                msg,
		})
		return
	}
	if len(healthy) == 1 {
		w.Header().Set("X-Columbina-Outage-Warning", fmt.Sprintf("service %q running on single replica", serviceName))
	}

	startIdx := m.nextIndex(serviceName)
	for attempt := 0; attempt < len(healthy); attempt++ {
		target := healthy[(startIdx+uint64(attempt))%uint64(len(healthy))]
		u, err := url.Parse(target.EndpointURL)
		if err != nil {
			continue
		}
		var proxyErr error
		proxy := httputil.NewSingleHostReverseProxy(u)
		proxy.ErrorHandler = func(_ http.ResponseWriter, _ *http.Request, e error) {
			proxyErr = e
		}
		origPath := r.URL.Path
		if stripPrefix != "" {
			r.URL.Path = strings.TrimPrefix(origPath, stripPrefix)
			if r.URL.Path == "" {
				r.URL.Path = "/"
			}
		}
		w.Header().Set("X-Columbina-Worker", target.WorkerID)
		proxy.ServeHTTP(w, r)
		if proxyErr == nil {
			return
		}
		r.URL.Path = origPath
		_ = m.store.UpdateServiceHealth(serviceName, target.WorkerID, "unhealthy", time.Now().UTC())
	}
	msg := fmt.Sprintf("all healthy replicas of service %q failed to respond", serviceName)
	w.Header().Set("X-Columbina-Outage-Warning", msg)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error":   "all_replicas_unreachable",
		"service": serviceName,
		"message": msg,
	})
}

func (m *Manager) nextIndex(serviceName string) uint64 {
	m.rrMu.Lock()
	c, ok := m.rrCounter[serviceName]
	if !ok {
		c = &atomic.Uint64{}
		m.rrCounter[serviceName] = c
	}
	m.rrMu.Unlock()
	return c.Add(1) - 1
}
