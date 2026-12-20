//go:build linux

package procgroup

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const cgroupRoot = "/sys/fs/cgroup"
const columbinaCgroupParent = "/sys/fs/cgroup/columbina"

var leafSeq atomic.Int64

type linuxRunner struct{}

func newOSRunner() Runner {
	return &linuxRunner{}
}

func createCgroupLeaf(limits Limits) (leafDir string, fd *os.File, ok bool) {
	// Only attempt cgroups v2 if unified hierarchy exists and is writable.
	if _, err := os.Stat(filepath.Join(cgroupRoot, "cgroup.controllers")); err != nil {
		return "", nil, false
	}
	if err := os.MkdirAll(columbinaCgroupParent, 0o755); err != nil {
		return "", nil, false
	}
	// Enable cpu, memory, and pids controllers in parent subtree_control best-effort.
	_ = os.WriteFile(filepath.Join(cgroupRoot, "cgroup.subtree_control"), []byte("+cpu +memory +pids"), 0o644)
	_ = os.WriteFile(filepath.Join(columbinaCgroupParent, "cgroup.subtree_control"), []byte("+cpu +memory +pids"), 0o644)

	name := limits.Label
	if name == "" {
		name = "job"
	}
	name = sanitizeCGName(name)
	leafDir = filepath.Join(columbinaCgroupParent, fmt.Sprintf("%s_%d_%d", name, os.Getpid(), leafSeq.Add(1)))
	if err := os.Mkdir(leafDir, 0o755); err != nil {
		return "", nil, false
	}
	// Apply CPU cap if configured.
	if limits.CPUPercent > 0 && limits.CPUPercent < 100 {
		quota := limits.CPUPercent * runtime.NumCPU() * 1000
		if quota < 1000 {
			quota = 1000
		}
		_ = os.WriteFile(filepath.Join(leafDir, "cpu.max"), []byte(fmt.Sprintf("%d 100000", quota)), 0o644)
	}
	// Apply memory cap if configured.
	if limits.MemoryMB > 0 {
		memBytes := int64(limits.MemoryMB) * 1024 * 1024
		_ = os.WriteFile(filepath.Join(leafDir, "memory.max"), []byte(strconv.FormatInt(memBytes, 10)), 0o644)
	}
	// Open directory FD for atomic kernel placement via SysProcAttr.UseCgroupFD.
	rawFD, err := unix.Open(leafDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		_ = os.Remove(leafDir)
		return "", nil, false
	}
	return leafDir, os.NewFile(uintptr(rawFD), leafDir), true
}

func sanitizeCGName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "job"
	}
	return b.String()
}

func (r *linuxRunner) Run(ctx context.Context, cmd *exec.Cmd, limits Limits, yieldCh <-chan struct{}) (bool, error) {
	grace := defaultGrace(limits.GracePeriod)
	leafDir, cgFile, useCG := createCgroupLeaf(limits)
	if useCG {
		defer func() {
			if cgFile != nil {
				_ = cgFile.Close()
			}
			_ = os.Remove(leafDir)
		}()
	}

	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	if useCG {
		cmd.SysProcAttr.UseCgroupFD = true
		cmd.SysProcAttr.CgroupFD = int(cgFile.Fd())
	}

	if err := cmd.Start(); err != nil {
		return false, err
	}
	if useCG {
		// Child is already atomically inside the cgroup; close dir FD immediately.
		_ = cgFile.Close()
		cgFile = nil
	}

	pid := cmd.Process.Pid
	// Lower priority so local owner interactive work always wins CPU contention.
	_ = unix.Setpriority(unix.PRIO_PROCESS, pid, 10)

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	select {
	case err := <-waitCh:
		if useCG {
			killCgroup(leafDir, unix.SIGKILL)
		}
		return false, err
	case <-yieldCh:
		return terminateLinux(pid, leafDir, useCG, limits.YieldFile, grace, waitCh, true)
	case <-ctx.Done():
		return terminateLinux(pid, leafDir, useCG, limits.YieldFile, grace, waitCh, true)
	}
}

func terminateLinux(pid int, leafDir string, useCG bool, yieldFile string, grace time.Duration, waitCh <-chan error, yielded bool) (bool, error) {
	if yieldFile != "" {
		_ = os.WriteFile(yieldFile, []byte("yield\n"), 0o644)
	}
	// Cooperative phase: SIGTERM to process group and all cgroup members.
	_ = unix.Kill(-pid, unix.SIGTERM)
	if useCG {
		killCgroup(leafDir, unix.SIGTERM)
	}

	timer := time.NewTimer(grace)
	defer timer.Stop()

	select {
	case err := <-waitCh:
		// Even if leader exited cleanly, hard-kill any lingering grandchildren in cgroup/pgid.
		if useCG {
			hardKillCgroup(leafDir)
		}
		_ = unix.Kill(-pid, unix.SIGKILL)
		return yielded, err
	case <-timer.C:
		// Grace period exceeded: enforce atomic hard process-group / cgroup v2 kill.
		if useCG {
			hardKillCgroup(leafDir)
		}
		_ = unix.Kill(-pid, unix.SIGKILL)
		err := <-waitCh
		return yielded, err
	}
}

func killCgroup(leafDir string, sig unix.Signal) {
	data, err := os.ReadFile(filepath.Join(leafDir, "cgroup.procs"))
	if err != nil {
		return
	}
	for _, line := range strings.Fields(string(data)) {
		p, err := strconv.Atoi(line)
		if err == nil && p > 0 {
			_ = unix.Kill(p, sig)
		}
	}
}

func hardKillCgroup(leafDir string) {
	// Atomic kernel cgroup.kill (Linux 5.14+) kills every process including fork-bombs.
	killPath := filepath.Join(leafDir, "cgroup.kill")
	if err := os.WriteFile(killPath, []byte("1"), 0o644); err == nil {
		return
	}
	// Fallback: SIGKILL every PID listed in cgroup.procs repeatedly until drained.
	for i := 0; i < 5; i++ {
		killCgroup(leafDir, unix.SIGKILL)
		time.Sleep(10 * time.Millisecond)
	}
}
