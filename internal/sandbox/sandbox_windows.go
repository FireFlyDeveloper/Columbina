//go:build windows

package sandbox

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

func detectOSBackends() []string {
	var backends []string
	if probeWin("docker", "info") {
		backends = append(backends, "docker")
	}
	if probeWin("wsl", "--status") {
		backends = append(backends, "wsl2")
	}
	return backends
}

func probeWin(bin string, arg string) bool {
	if _, err := exec.LookPath(bin); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return exec.CommandContext(ctx, bin, arg).Run() == nil
}

func prepareOS(cfg Config) (*PreparedCommand, error) {
	profile := strings.ToLower(strings.TrimSpace(cfg.Profile))
	if profile == "" {
		profile = ProfileStrict
	}
	if profile == ProfileNone {
		cmd := exec.Command(cfg.Command[0], cfg.Command[1:]...)
		cmd.Dir = cfg.WorkDir
		cmd.Env = cfg.Env
		return &PreparedCommand{Backend: "none", Cmd: cmd, Cleanup: func() {}}, nil
	}

	// 1. Dedicated low-privilege local OS user with NTFS ACLs scoped strictly to scratch directories.
	if cfg.RestrictedWindowsUser != "" {
		workAbs, _ := filepath.Abs(cfg.WorkDir)
		stageAbs, _ := filepath.Abs(cfg.StagingDir)
		// Restrict ACLs on scratch directories exclusively to the dedicated sandbox account.
		_ = exec.Command("icacls", workAbs, "/inheritance:r", "/grant:r", cfg.RestrictedWindowsUser+":(OI)(CI)M").Run()
		_ = exec.Command("icacls", stageAbs, "/inheritance:r", "/grant:r", cfg.RestrictedWindowsUser+":(OI)(CI)M").Run()
		cmdLine := strings.Join(cfg.Command, " ")
		cmd := exec.Command("runas", "/user:"+cfg.RestrictedWindowsUser, "cmd.exe /C cd /D "+workAbs+" && "+cmdLine)
		return &PreparedCommand{Backend: "windows_restricted_user", Cmd: cmd, Cleanup: func() {}}, nil
	}

	backends := detectOSBackends()
	if len(backends) > 0 && backends[0] == "docker" {
		workAbs, _ := filepath.Abs(cfg.WorkDir)
		stageAbs, _ := filepath.Abs(cfg.StagingDir)
		args := []string{"run", "--rm", "--cap-drop=ALL", "-v", workAbs + ":/workspace", "-v", stageAbs + ":/staging", "-w", "/workspace"}
		if !cfg.AllowNetwork {
			args = append(args, "--network=none")
		}
		args = append(args, "golang:1.24")
		args = append(args, cfg.Command...)
		return &PreparedCommand{Backend: "docker", Cmd: exec.Command("docker", args...), Cleanup: func() {}}, nil
	}
	if len(backends) > 0 {
		for _, b := range backends {
			if b == "wsl2" {
				workAbs, _ := filepath.Abs(cfg.WorkDir)
				args := append([]string{"--cd", workAbs, "--exec"}, cfg.Command...)
				return &PreparedCommand{Backend: "wsl2", Cmd: exec.Command("wsl", args...), Cleanup: func() {}}, nil
			}
		}
	}

	if profile == ProfileStrict {
		return nil, fmt.Errorf("%w: configure WSL2/Docker or a dedicated low-privilege Windows user", ErrNoSandboxAvailable)
	}
	cmd := exec.Command(cfg.Command[0], cfg.Command[1:]...)
	cmd.Dir = cfg.WorkDir
	cmd.Env = cfg.Env
	return &PreparedCommand{Backend: "none", Cmd: cmd, Cleanup: func() {}}, nil
}
