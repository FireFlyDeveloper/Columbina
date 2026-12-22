package worker

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"columbina/internal/cache"
	"columbina/internal/sandbox"
	"columbina/internal/storage"
	"columbina/internal/types"
)

var (
	staticProbeMu         sync.Mutex
	staticProbeOnce       sync.Once
	staticProbeRefreshing bool
	staticProbeAt         time.Time
	cachedGPUs            []types.GPUInfo
	cachedRuntimes        []string
	cachedCodecs          []string
	cachedBackends        []string
)

func refreshStaticCapabilities() {
	gpus := probeGPUs()
	runtimes := probeRuntimes()
	codecs := probeCodecs()
	backends := sandbox.DetectBackends()

	staticProbeMu.Lock()
	cachedGPUs = gpus
	cachedRuntimes = runtimes
	cachedCodecs = codecs
	cachedBackends = backends
	staticProbeAt = time.Now()
	staticProbeRefreshing = false
	staticProbeMu.Unlock()
}

// probeLiveResourceCapabilities samples only fast host memory/disk/CPU counters with zero
// subprocess calls or mutex waits, keeping lease heartbeats responsive under load.
func probeLiveResourceCapabilities(dataDir string) types.CapabilityRecord {
	ramMB, availRAMMB, freeDiskMB, cpuUsagePct, sampled := probeSystemResources(dataDir)
	return types.CapabilityRecord{
		RAMMB:                ramMB,
		AvailableRAMMB:       availRAMMB,
		CPUUsagePercent:      cpuUsagePct,
		LiveResourcesSampled: sampled,
		FreeDiskMB:           freeDiskMB,
	}
}

// Config holds persisted per-worker configuration and owner consent settings.
type Config struct {
	WorkerID              string              `json:"worker_id"`
	WorkerName            string              `json:"worker_name"`
	CoordinatorURL        string              `json:"coordinator_url"`
	CertSerial            string              `json:"cert_serial"`
	CACertPath            string              `json:"ca_cert_path"`
	ClientCertPath        string              `json:"client_cert_path"`
	ClientKeyPath         string              `json:"client_key_path"`
	IPCAddr               string              `json:"ipc_addr"`
	AssumeIdle            bool                `json:"assume_idle"`
	RequireTrayTelemetry  bool                `json:"require_tray_telemetry"`
	LocalToCoordinator    bool                `json:"local_to_coordinator,omitempty"`
	RestrictedWindowsUser string              `json:"restricted_windows_user,omitempty"`
	StorageMounts         map[string]string   `json:"storage_mounts"`
	ServicePorts          map[string]int      `json:"service_ports"`
	Consent               types.ConsentConfig `json:"consent"`
	HeartbeatIntervalSec  int                 `json:"heartbeat_interval_sec"`
	PollIntervalMS        int                 `json:"poll_interval_ms"`
}

// DefaultConfig returns safe owner-first defaults (opted_in=false, gpu=idle_only, live services off).
func DefaultConfig() Config {
	hn, _ := os.Hostname()
	return Config{
		WorkerName:           hn,
		StorageMounts:        map[string]string{},
		ServicePorts:         map[string]int{},
		Consent:              types.DefaultConsentConfig(),
		HeartbeatIntervalSec: 3,
		PollIntervalMS:       500,
	}
}

// LoadConfig reads worker.json from dataDir.
func LoadConfig(dataDir string) (Config, error) {
	p := filepath.Join(dataDir, "worker.json")
	data, err := os.ReadFile(p)
	if err != nil {
		return DefaultConfig(), err
	}
	cfg := DefaultConfig()
	if err := json.Unmarshal(data, &cfg); err != nil {
		return cfg, err
	}
	if cfg.StorageMounts == nil {
		cfg.StorageMounts = map[string]string{}
	}
	if cfg.ServicePorts == nil {
		cfg.ServicePorts = map[string]int{}
	}
	cfg.Consent.MaxConcurrentJobs = cfg.Consent.EffectiveMaxConcurrentJobs()
	if cfg.Consent.ServicesEnabled == nil {
		cfg.Consent.ServicesEnabled = map[string]bool{}
	}
	if cfg.Consent.GPUPolicy == "" {
		cfg.Consent.GPUPolicy = types.GPUPolicyIdleOnly
	}
	if cfg.Consent.MaxHostCPUPercent <= 0 {
		cfg.Consent.MaxHostCPUPercent = 90
	}
	if cfg.Consent.MaxHostRAMPercent <= 0 {
		cfg.Consent.MaxHostRAMPercent = 90
	}
	if cfg.Consent.MinFreeDiskMB <= 0 {
		cfg.Consent.MinFreeDiskMB = 512
	}
	if cfg.HeartbeatIntervalSec <= 0 {
		cfg.HeartbeatIntervalSec = 3
	}
	if cfg.PollIntervalMS <= 0 {
		cfg.PollIntervalMS = 500
	}
	return cfg, nil
}

// SaveConfig writes worker.json atomically to dataDir.
func SaveConfig(dataDir string, cfg Config) error {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	p := filepath.Join(dataDir, "worker.json")
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

// ProbeCapabilities gathers live host OS, CPU, RAM, disk, GPU, runtimes, codecs, cached models,
// mounted shared paths, and sandbox backends. Static subprocess probes are refreshed asynchronously
// after the initial probe so callers never stall on subprocesses during lease execution or heartbeats.
func ProbeCapabilities(dataDir string, mapper *storage.PathMapper, modelCache *cache.LRUCache) types.CapabilityRecord {
	hn, _ := os.Hostname()
	ramMB, availRAMMB, freeDiskMB, cpuUsagePct, sampled := probeSystemResources(dataDir)

	staticProbeOnce.Do(refreshStaticCapabilities)

	staticProbeMu.Lock()
	if time.Since(staticProbeAt) >= 30*time.Second && !staticProbeRefreshing {
		staticProbeRefreshing = true
		go refreshStaticCapabilities()
	}
	gpus := append([]types.GPUInfo(nil), cachedGPUs...)
	runtimes := append([]string(nil), cachedRuntimes...)
	codecs := append([]string(nil), cachedCodecs...)
	backends := append([]string(nil), cachedBackends...)
	staticProbeMu.Unlock()

	cap := types.CapabilityRecord{
		OS:                   runtime.GOOS,
		Arch:                 runtime.GOARCH,
		Hostname:             hn,
		CPUCores:             runtime.NumCPU(),
		RAMMB:                ramMB,
		AvailableRAMMB:       availRAMMB,
		CPUUsagePercent:      cpuUsagePct,
		LiveResourcesSampled: sampled,
		FreeDiskMB:           freeDiskMB,
		GPUs:                 gpus,
		Runtimes:             runtimes,
		Codecs:               codecs,
		StorageMounts:        mapper.AvailableMountNames(),
		SandboxBackends:      backends,
	}
	if modelCache != nil {
		cap.CachedModels = modelCache.ListKeys()
	}
	return cap
}

func probeRuntimes() []string {
	candidates := []string{"go", "python3", "git", "ffmpeg", "docker", "podman", "unshare", "node"}
	var found []string
	for _, bin := range candidates {
		if _, err := exec.LookPath(bin); err == nil {
			found = append(found, bin)
		}
	}
	return found
}

func probeGPUs() []types.GPUInfo {
	if _, err := exec.LookPath("nvidia-smi"); err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=name,memory.total", "--format=csv,noheader,nounits")
	hideCommandWindow(cmd)
	out, err := cmd.Output()
	if err != nil {
		return nil
	}
	var gpus []types.GPUInfo
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		parts := strings.Split(line, ",")
		if len(parts) < 2 {
			continue
		}
		vram, _ := strconv.Atoi(strings.TrimSpace(parts[1]))
		gpus = append(gpus, types.GPUInfo{
			Name:   strings.TrimSpace(parts[0]),
			Vendor: "nvidia",
			VRAMMB: vram,
		})
	}
	return gpus
}

func probeCodecs() []string {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-codecs")
	hideCommandWindow(cmd)
	out, err := cmd.Output()
	if err != nil {
		return nil
	}
	text := string(out)
	var found []string
	for _, codec := range []string{"h264", "hevc", "vp9", "av1", "aac", "opus"} {
		if strings.Contains(text, codec) {
			found = append(found, codec)
		}
	}
	return found
}
