package scheduler

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"columbina/internal/types"
)

var validStrictSandboxBackends = []string{
	"docker",
	"podman",
	"linux_namespace",
	"wsl2",
	"windows_restricted_user",
}

const (
	// DefaultMaxHostCPUPercent skips dispatch when live host CPU usage meets or exceeds this value.
	DefaultMaxHostCPUPercent = 90
	// DefaultMaxHostRAMPercent skips dispatch when live host RAM usage meets or exceeds this value.
	DefaultMaxHostRAMPercent = 90
	// DefaultMinFreeDiskMB skips dispatch when worker free disk falls below this safety floor.
	DefaultMinFreeDiskMB = 512
)

// CheckResourcePressure evaluates live host CPU, available RAM, and free disk against the
// worker's consent safety limits. Legacy or synthetic workers with LiveResourcesSampled=false
// are never falsely rejected.
func CheckResourcePressure(worker *types.Worker) (bool, []string) {
	if worker == nil || !worker.Capabilities.LiveResourcesSampled {
		return false, nil
	}
	var reasons []string
	cap := worker.Capabilities

	maxCPU := worker.Consent.MaxHostCPUPercent
	if maxCPU <= 0 {
		maxCPU = DefaultMaxHostCPUPercent
	}
	maxRAM := worker.Consent.MaxHostRAMPercent
	if maxRAM <= 0 {
		maxRAM = DefaultMaxHostRAMPercent
	}
	minDisk := worker.Consent.MinFreeDiskMB
	if minDisk <= 0 {
		minDisk = DefaultMinFreeDiskMB
	}

	if maxCPU < 100 && cap.CPUUsagePercent >= maxCPU {
		reasons = append(reasons, fmt.Sprintf("host CPU usage %d%% >= limit %d%%", cap.CPUUsagePercent, maxCPU))
	}
	if cap.RAMMB > 0 && maxRAM < 100 {
		avail := cap.AvailableRAMMB
		if avail < 0 {
			avail = 0
		} else if avail > cap.RAMMB {
			avail = cap.RAMMB
		}
		usedPct := ((cap.RAMMB - avail) * 100) / cap.RAMMB
		if usedPct >= maxRAM {
			reasons = append(reasons, fmt.Sprintf("host RAM usage %d%% >= limit %d%% (%d MB available)", usedPct, maxRAM, avail))
		}
	}
	if minDisk > 0 && cap.FreeDiskMB < minDisk {
		reasons = append(reasons, fmt.Sprintf("host free disk %d MB < safety floor %d MB", cap.FreeDiskMB, minDisk))
	}
	return len(reasons) > 0, reasons
}

// Match performs strict fail-closed compatibility and owner-consent matching.
// It returns true only when every constraint passes; otherwise it returns all rejection reasons.
func Match(worker *types.Worker, job *types.Job, now time.Time, staleAfter time.Duration) (bool, []string) {
	var reasons []string
	if worker == nil || job == nil {
		return false, []string{"nil worker or job"}
	}
	if worker.RevokedAt != nil || worker.Status == types.WorkerRevoked {
		reasons = append(reasons, "worker is revoked")
	}
	if staleAfter > 0 {
		if worker.LastSeenAt == nil || now.Sub(*worker.LastSeenAt) > staleAfter {
			reasons = append(reasons, "worker heartbeat is stale")
		}
	}
	if !worker.Consent.OptedIn {
		reasons = append(reasons, "owner has not opted in")
	}
	if worker.Consent.Paused {
		reasons = append(reasons, "worker is paused by owner")
	}
	if !worker.Capabilities.IsLocal {
		if !worker.Idle.IsIdle || worker.Idle.UserActive {
			reasons = append(reasons, "host is not idle / owner is active")
		}
		if worker.Idle.InQuietHours {
			reasons = append(reasons, "host is in owner quiet hours")
		}
	}
	if overloaded, pReasons := CheckResourcePressure(worker); overloaded {
		reasons = append(reasons, pReasons...)
	}
	if worker.Capabilities.LiveResourcesSampled && job.Requirements.MinRAMMB > 0 && worker.Capabilities.AvailableRAMMB < job.Requirements.MinRAMMB {
		reasons = append(reasons, fmt.Sprintf("insufficient available RAM MB: need %d got %d", job.Requirements.MinRAMMB, worker.Capabilities.AvailableRAMMB))
	}

	req := job.Requirements
	if req.RequireGPU {
		if worker.Consent.GPUPolicy == types.GPUPolicyDisabled {
			reasons = append(reasons, "GPU compute disabled by owner consent policy")
		} else if worker.Consent.GPUPolicy == "" || worker.Consent.GPUPolicy == types.GPUPolicyIdleOnly {
			if !worker.Idle.IsIdle || worker.Idle.UserActive {
				reasons = append(reasons, "GPU policy is idle_only and owner is active")
			}
		}
	}

	_, hwReasons := MatchesHardwareAndCapabilities(worker, job)
	reasons = append(reasons, hwReasons...)

	return len(reasons) == 0, reasons
}

// MatchesHardwareAndCapabilities checks only host hardware, runtime, codec, mount, and sandbox
// compatibility, ignoring ephemeral idle/pause consent flags.
func MatchesHardwareAndCapabilities(worker *types.Worker, job *types.Job) (bool, []string) {
	var reasons []string
	if worker == nil || job == nil {
		return false, []string{"nil worker or job"}
	}
	req := job.Requirements
	cap := worker.Capabilities

	if req.OS != "" && !strings.EqualFold(req.OS, cap.OS) {
		reasons = append(reasons, fmt.Sprintf("OS mismatch: need %s got %s", req.OS, cap.OS))
	}
	if req.Arch != "" && !strings.EqualFold(req.Arch, cap.Arch) {
		reasons = append(reasons, fmt.Sprintf("arch mismatch: need %s got %s", req.Arch, cap.Arch))
	}
	if req.MinCPUCores > 0 && cap.CPUCores < req.MinCPUCores {
		reasons = append(reasons, fmt.Sprintf("insufficient CPU cores: need %d got %d", req.MinCPUCores, cap.CPUCores))
	}
	if req.MinRAMMB > 0 && cap.RAMMB < req.MinRAMMB {
		reasons = append(reasons, fmt.Sprintf("insufficient RAM MB: need %d got %d", req.MinRAMMB, cap.RAMMB))
	}
	if req.MinFreeDiskMB > 0 && cap.FreeDiskMB < req.MinFreeDiskMB {
		reasons = append(reasons, fmt.Sprintf("insufficient free disk MB: need %d got %d", req.MinFreeDiskMB, cap.FreeDiskMB))
	}

	if req.RequireGPU {
		var maxVRAM int
		for _, g := range cap.GPUs {
			if g.VRAMMB > maxVRAM {
				maxVRAM = g.VRAMMB
			}
		}
		if len(cap.GPUs) == 0 {
			reasons = append(reasons, "no GPU advertised")
		} else if req.MinVRAMMB > 0 && maxVRAM < req.MinVRAMMB {
			reasons = append(reasons, fmt.Sprintf("insufficient GPU VRAM MB: need %d got %d", req.MinVRAMMB, maxVRAM))
		}
	}

	for _, rt := range req.RequiredRuntimes {
		if !containsFold(cap.Runtimes, rt) {
			reasons = append(reasons, fmt.Sprintf("missing required runtime %q", rt))
		}
	}
	for _, codec := range req.RequiredCodecs {
		if !containsFold(cap.Codecs, codec) {
			reasons = append(reasons, fmt.Sprintf("missing required codec %q", codec))
		}
	}
	for _, mount := range req.RequiredMounts {
		if !containsFold(cap.StorageMounts, mount) {
			reasons = append(reasons, fmt.Sprintf("missing required storage mount %q", mount))
		}
	}
	if strings.EqualFold(req.SandboxProfile, "strict") {
		hasSandbox := false
		for _, b := range cap.SandboxBackends {
			if slices.Contains(validStrictSandboxBackends, strings.ToLower(b)) {
				hasSandbox = true
				break
			}
		}
		if !hasSandbox {
			reasons = append(reasons, "no strict sandbox backend available")
		}
	}

	return len(reasons) == 0, reasons
}

// RoutingConfig defines cluster-level defaults for job load balancing between remote and local workers.
type RoutingConfig struct {
	DefaultPolicy      types.ExecutionPolicy
	DefaultFallbackSec int
	StaleWorkerAfter   time.Duration
	WorkerLoads        map[string]WorkerLoad
}

// WorkerLoad captures active leases, including GPU leases, for dispatch decisions.
type WorkerLoad struct {
	ActiveSlots int
	GPUActive   int
}

func workerHasCapacity(worker *types.Worker, job *types.Job, loads map[string]WorkerLoad) bool {
	if loads == nil {
		return worker.Status != types.WorkerBusy
	}
	load := loads[worker.ID]
	return load.ActiveSlots < worker.Consent.EffectiveMaxConcurrentJobs() && (!job.Requirements.RequireGPU || load.GPUActive == 0)
}

const minPreferenceHold = 3 * time.Second

// AllowDispatch evaluates Match plus the effective ExecutionPolicy (prefer_remote, prefer_local,
// remote_only) to decide whether worker may claim job at time now given the current cluster workers.
func AllowDispatch(worker *types.Worker, job *types.Job, allWorkers []types.Worker, cfg RoutingConfig, now time.Time) (bool, []string) {
	if ok, reasons := Match(worker, job, now, cfg.StaleWorkerAfter); !ok {
		return false, reasons
	}

	policy := job.Requirements.ExecutionPolicy
	if policy == "" {
		policy = cfg.DefaultPolicy
	}
	if policy == "" {
		policy = types.PolicyPreferRemote
	}
	if !types.ValidExecutionPolicy(policy) {
		return false, []string{fmt.Sprintf("invalid execution policy %q", policy)}
	}

	fallbackSec := cfg.DefaultFallbackSec
	if job.Requirements.RemoteFallbackSec > 0 {
		fallbackSec = job.Requirements.RemoteFallbackSec
	} else if fallbackSec < 0 {
		fallbackSec = 15
	}
	fallbackWait := time.Duration(fallbackSec) * time.Second

	queuedSince := job.CreatedAt
	if !job.UpdatedAt.IsZero() && job.UpdatedAt.After(queuedSince) {
		queuedSince = job.UpdatedAt
	}
	var waited time.Duration
	if !queuedSince.IsZero() {
		waited = now.Sub(queuedSince)
	}

	switch policy {
	case types.PolicyRemoteOnly:
		if worker.Capabilities.IsLocal {
			return false, []string{"job execution_policy is remote_only"}
		}
		return true, nil

	case types.PolicyPreferRemote:
		if !worker.Capabilities.IsLocal {
			return true, nil
		}
		var capableHoldingRemote bool
		var idleEligibleRemote bool
		for i := range allWorkers {
			w := &allWorkers[i]
			if w.ID == worker.ID || w.Capabilities.IsLocal {
				continue
			}
			if w.RevokedAt != nil || w.Status == types.WorkerRevoked {
				continue
			}
			if cfg.StaleWorkerAfter > 0 && (w.LastSeenAt == nil || now.Sub(*w.LastSeenAt) > cfg.StaleWorkerAfter) {
				continue
			}
			if !w.Consent.OptedIn {
				continue
			}
			if job.Requirements.RequireGPU && w.Consent.GPUPolicy == types.GPUPolicyDisabled {
				continue
			}
			if hwOK, _ := MatchesHardwareAndCapabilities(w, job); !hwOK {
				continue
			}
			if !workerHasCapacity(w, job, cfg.WorkerLoads) {
				// Already running a job; allow immediate overflow to another idle worker (including local)
				// unless another compatible remote worker is idle or holding.
				continue
			}
			capableHoldingRemote = true
			if ok, _ := Match(w, job, now, cfg.StaleWorkerAfter); ok {
				idleEligibleRemote = true
				break
			}
		}
		if idleEligibleRemote {
			hold := fallbackWait
			if hold < minPreferenceHold {
				hold = minPreferenceHold
			}
			if waited < hold {
				return false, []string{"holding local fallback while idle eligible remote worker is online"}
			}
		} else if capableHoldingRemote && waited < fallbackWait {
			return false, []string{"holding local fallback while capable remote worker is temporarily unavailable"}
		}
		return true, nil

	case types.PolicyPreferLocal:
		if worker.Capabilities.IsLocal {
			return true, nil
		}
		for i := range allWorkers {
			w := &allWorkers[i]
			if w.ID == worker.ID || !w.Capabilities.IsLocal {
				continue
			}
			if ok, _ := Match(w, job, now, cfg.StaleWorkerAfter); ok && workerHasCapacity(w, job, cfg.WorkerLoads) {
				if waited < minPreferenceHold {
					return false, []string{"holding remote dispatch briefly for idle local worker"}
				}
				break
			}
		}
		return true, nil

	default:
		return true, nil
	}
}

func containsFold(slice []string, target string) bool {
	t := strings.ToLower(strings.TrimSpace(target))
	for _, s := range slice {
		if strings.ToLower(strings.TrimSpace(s)) == t {
			return true
		}
	}
	return false
}
