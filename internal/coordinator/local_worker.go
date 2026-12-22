package coordinator

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"

	"columbina/internal/types"
	"columbina/internal/worker"
)

func (s *Server) localWorkerDir() string {
	return filepath.Join(s.cfg.DataDir, "local-worker")
}

func (s *Server) loopbackMTLSURL() string {
	host, port, err := net.SplitHostPort(s.mtlsAddr)
	if err != nil {
		return "https://127.0.0.1:8443"
	}
	if host == "::1" {
		return fmt.Sprintf("https://[::1]:%s", port)
	}
	return fmt.Sprintf("https://127.0.0.1:%s", port)
}

func (s *Server) startLocalWorker() error {
	if !s.cfg.LocalWorkerEnabled || s.routingConfig(nil).DefaultPolicy == types.PolicyRemoteOnly {
		return nil
	}
	s.localMu.Lock()
	if s.localCancel != nil {
		s.localMu.Unlock()
		return nil
	}
	s.localMu.Unlock()

	localDir := s.localWorkerDir()
	if err := os.MkdirAll(localDir, 0o700); err != nil {
		return fmt.Errorf("create local worker dir: %w", err)
	}

	mtlsURL := s.loopbackMTLSURL()
	hn, _ := os.Hostname()
	workerName := "coordinator-local"
	if hn != "" {
		workerName = hn + " (local)"
	}

	cfg, err := worker.LoadConfig(localDir)
	needsPair := err != nil || cfg.WorkerID == "" || cfg.CACertPath == "" || cfg.ClientCertPath == "" || cfg.ClientKeyPath == ""
	if !needsPair {
		if _, err := os.Stat(cfg.CACertPath); err != nil {
			needsPair = true
		} else if _, err := os.Stat(cfg.ClientCertPath); err != nil {
			needsPair = true
		} else if _, err := os.Stat(cfg.ClientKeyPath); err != nil {
			needsPair = true
		} else {
			existing, getErr := s.store.GetWorker(cfg.WorkerID)
			if getErr != nil || existing.RevokedAt != nil || existing.Status == types.WorkerRevoked || existing.CertSerial != cfg.CertSerial {
				needsPair = true
			}
		}
	}

	if needsPair {
		tok, err := s.store.CreatePairingToken("local-coordinator", 5*time.Minute, time.Now().UTC())
		if err != nil {
			return fmt.Errorf("create local pairing token: %w", err)
		}
		baseCfg := worker.DefaultConfig()
		baseCfg.WorkerName = workerName
		pairCtx, pairCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer pairCancel()
		paired, err := worker.Pair(pairCtx, mtlsURL, tok.Token, s.ca.Fingerprint, localDir, baseCfg)
		if err != nil {
			return fmt.Errorf("pair local fallback worker: %w", err)
		}
		cfg = paired
	}

	mounts := make(map[string]string, len(s.cfg.SharedMounts))
	for k, v := range s.cfg.SharedMounts {
		mounts[k] = v
	}

	cfg.WorkerName = workerName
	cfg.CoordinatorURL = mtlsURL
	cfg.LocalToCoordinator = true
	cfg.AssumeIdle = true
	cfg.RequireTrayTelemetry = false
	cfg.Consent.OptedIn = true
	cfg.Consent.Paused = false
	cfg.Consent.CPUPercentCap = s.cfg.LocalWorkerCPUCap
	cfg.Consent.MemoryMBCap = s.cfg.LocalWorkerMemoryMB
	cfg.Consent.GPUPolicy = types.GPUPolicyIdleOnly
	cfg.Consent.MaxHostCPUPercent = s.cfg.LocalWorkerMaxCPUPercent
	cfg.Consent.MaxHostRAMPercent = 90
	cfg.Consent.MinFreeDiskMB = 512
	cfg.Consent.QuietHours = types.QuietHours{Enabled: false, Start: "22:00", End: "07:00"}
	cfg.Consent.ServicesEnabled = map[string]bool{}
	cfg.ServicePorts = map[string]int{}
	cfg.StorageMounts = mounts
	cfg.HeartbeatIntervalSec = 2
	cfg.PollIntervalMS = 400
	if err := worker.SaveConfig(localDir, cfg); err != nil {
		return fmt.Errorf("save local worker config: %w", err)
	}

	ag, err := worker.NewAgent(localDir, cfg)
	if err != nil {
		return fmt.Errorf("init local fallback worker: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.localMu.Lock()
	s.localCancel = cancel
	s.localDone = done
	s.localMu.Unlock()

	go func() {
		defer close(done)
		if err := ag.Run(ctx); err != nil && ctx.Err() == nil {
			log.Printf("local fallback worker exited: %v", err)
		}
	}()
	log.Printf("local fallback worker active: id=%s cpu_cap=%d%% mem_cap=%dMB", cfg.WorkerID, cfg.Consent.CPUPercentCap, cfg.Consent.MemoryMBCap)
	return nil
}

func (s *Server) stopLocalWorker() {
	s.localMu.Lock()
	cancel := s.localCancel
	done := s.localDone
	s.localCancel = nil
	s.localDone = nil
	s.localMu.Unlock()

	if cancel == nil {
		return
	}
	cancel()
	if done != nil {
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	}
}
