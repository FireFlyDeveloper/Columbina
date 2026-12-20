//go:build !linux && !windows

package procgroup

import (
	"context"
	"os"
	"os/exec"
	"time"
)

type otherRunner struct{}

func newOSRunner() Runner {
	return &otherRunner{}
}

func (r *otherRunner) Run(ctx context.Context, cmd *exec.Cmd, limits Limits, yieldCh <-chan struct{}) (bool, error) {
	grace := defaultGrace(limits.GracePeriod)
	if err := cmd.Start(); err != nil {
		return false, err
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	select {
	case err := <-waitCh:
		return false, err
	case <-yieldCh:
		if limits.YieldFile != "" {
			_ = os.WriteFile(limits.YieldFile, []byte("yield\n"), 0o644)
		}
		_ = cmd.Process.Signal(os.Interrupt)
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case err := <-waitCh:
			return true, err
		case <-timer.C:
			_ = cmd.Process.Kill()
			return true, <-waitCh
		}
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		return true, <-waitCh
	}
}
