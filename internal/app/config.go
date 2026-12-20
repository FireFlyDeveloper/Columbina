package app

import (
	"encoding/json"
	"os"
	"path/filepath"

	"columbina/internal/types"
)

// CoordinatorAppConfig stores desktop-app preferences for the embedded coordinator.
type CoordinatorAppConfig struct {
	AutoStart           bool                  `json:"auto_start"`
	MTLSListen          string                `json:"mtls_listen"`
	AdminListen         string                `json:"admin_listen"`
	RetentionDays       int                   `json:"retention_days"`
	SharedMounts        map[string]string     `json:"shared_mounts"`
	ExecutionPolicy     types.ExecutionPolicy `json:"execution_policy"`
	RemoteFallbackSec   int                   `json:"remote_fallback_sec"`
	LocalWorkerEnabled  bool                  `json:"local_worker_enabled"`
	LocalWorkerCPUCap   int                   `json:"local_worker_cpu_cap"`
	LocalWorkerMemoryMB int                   `json:"local_worker_memory_mb"`
}

// WorkerAppConfig stores desktop-app preferences for the embedded worker agent.
type WorkerAppConfig struct {
	AutoStart bool `json:"auto_start"`
}

// AppConfig holds persisted desktop app settings at <appDataDir>/app.json.
type AppConfig struct {
	Coordinator CoordinatorAppConfig `json:"coordinator"`
	Worker      WorkerAppConfig      `json:"worker"`
}

// DefaultAppDataDir returns the standard per-user config directory for Columbina.
func DefaultAppDataDir() string {
	if cfgDir, err := os.UserConfigDir(); err == nil && cfgDir != "" {
		return filepath.Join(cfgDir, "Columbina")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".columbina")
}

// DefaultAppConfig returns safe owner-first defaults.
func DefaultAppConfig() AppConfig {
	return AppConfig{
		Coordinator: CoordinatorAppConfig{
			AutoStart:           false,
			MTLSListen:          "0.0.0.0:8443",
			AdminListen:         "127.0.0.1:8080",
			RetentionDays:       14,
			SharedMounts:        map[string]string{},
			ExecutionPolicy:     types.PolicyPreferRemote,
			RemoteFallbackSec:   15,
			LocalWorkerEnabled:  true,
			LocalWorkerCPUCap:   50,
			LocalWorkerMemoryMB: 2048,
		},
		Worker: WorkerAppConfig{
			AutoStart: false,
		},
	}
}

// LoadAppConfig loads app.json from dataDir, returning defaults if not yet created.
func LoadAppConfig(dataDir string) AppConfig {
	cfg := DefaultAppConfig()
	data, err := os.ReadFile(filepath.Join(dataDir, "app.json"))
	if err != nil {
		return cfg
	}
	_ = json.Unmarshal(data, &cfg)
	if cfg.Coordinator.MTLSListen == "" {
		cfg.Coordinator.MTLSListen = "0.0.0.0:8443"
	}
	if cfg.Coordinator.AdminListen == "" {
		cfg.Coordinator.AdminListen = "127.0.0.1:8080"
	}
	if cfg.Coordinator.RetentionDays < 14 || cfg.Coordinator.RetentionDays > 30 {
		cfg.Coordinator.RetentionDays = 14
	}
	if cfg.Coordinator.SharedMounts == nil {
		cfg.Coordinator.SharedMounts = map[string]string{}
	}
	if !types.ValidExecutionPolicy(cfg.Coordinator.ExecutionPolicy) {
		cfg.Coordinator.ExecutionPolicy = types.PolicyPreferRemote
	}
	if cfg.Coordinator.RemoteFallbackSec < 0 || cfg.Coordinator.RemoteFallbackSec > 300 {
		cfg.Coordinator.RemoteFallbackSec = 15
	}
	if cfg.Coordinator.LocalWorkerCPUCap < 5 || cfg.Coordinator.LocalWorkerCPUCap > 100 {
		cfg.Coordinator.LocalWorkerCPUCap = 50
	}
	if cfg.Coordinator.LocalWorkerMemoryMB < 256 || cfg.Coordinator.LocalWorkerMemoryMB > 1048576 {
		cfg.Coordinator.LocalWorkerMemoryMB = 2048
	}
	return cfg
}

// SaveAppConfig persists app.json atomically.
func SaveAppConfig(dataDir string, cfg AppConfig) error {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	p := filepath.Join(dataDir, "app.json")
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}
