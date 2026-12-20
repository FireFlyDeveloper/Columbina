//go:build linux

package procgroup

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestHardPreemptionKillsStubbornGrandchild(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "grandchild.pid")
	yieldFile := filepath.Join(dir, "yield.signal")

	// Parent ignores SIGTERM and spawns a grandchild sleep 60.
	script := `trap '' TERM; sleep 60 & echo $! > "$1"; while true; do sleep 0.2; done`
	cmd := exec.Command("/bin/sh", "-c", script, "sh", pidFile)
	yieldCh := make(chan struct{})

	runner := NewRunner()
	start := time.Now()
	done := make(chan struct {
		yielded bool
		err     error
	}, 1)
	go func() {
		y, err := runner.Run(context.Background(), cmd, Limits{
			Label:       "test_preempt",
			CPUPercent:  50,
			MemoryMB:    256,
			GracePeriod: 400 * time.Millisecond,
			YieldFile:   yieldFile,
		}, yieldCh)
		done <- struct {
			yielded bool
			err     error
		}{y, err}
	}()

	// Wait for grandchild PID file.
	var grandchildPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(pidFile)
		if err == nil {
			p, convErr := strconv.Atoi(strings.TrimSpace(string(data)))
			if convErr == nil && p > 0 {
				grandchildPID = p
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if grandchildPID == 0 {
		close(yieldCh)
		t.Fatal("grandchild PID was not written")
	}

	preemptStart := time.Now()
	close(yieldCh)

	res := <-done
	elapsed := time.Since(preemptStart)
	if !res.yielded {
		t.Fatalf("expected yielded=true, err=%v", res.err)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("hard preemption took too long: %v (total %v)", elapsed, time.Since(start))
	}
	if _, err := os.Stat(yieldFile); err != nil {
		t.Fatalf("expected yield sentinel file to be written: %v", err)
	}

	// Verify grandchild is dead (allow brief kernel reap window).
	reapDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(reapDeadline) {
		err := unix.Kill(grandchildPID, 0)
		if errors.Is(err, unix.ESRCH) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = unix.Kill(grandchildPID, unix.SIGKILL)
	t.Fatalf("grandchild PID %d survived hard preemption!", grandchildPID)
}
