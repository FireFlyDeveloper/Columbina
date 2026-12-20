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
	if !worker.Idle.IsIdle || worker.Idle.UserActive {
		reasons = append(reasons, "host is not idle / owner is active")
	}
	if worker.Idle.InQuietHours {
		reasons = append(reasons, "host is in owner quiet hours")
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
		if worker.Consent.GPUPolicy == types.GPUPolicyDisabled {
			reasons = append(reasons, "GPU compute disabled by owner consent policy")
		} else if worker.Consent.GPUPolicy == "" || worker.Consent.GPUPolicy == types.GPUPolicyIdleOnly {
			if !worker.Idle.IsIdle || worker.Idle.UserActive {
				reasons = append(reasons, "GPU policy is idle_only and owner is active")
			}
		}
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

func containsFold(slice []string, target string) bool {
	t := strings.ToLower(strings.TrimSpace(target))
	for _, s := range slice {
		if strings.ToLower(strings.TrimSpace(s)) == t {
			return true
		}
	}
	return false
}
