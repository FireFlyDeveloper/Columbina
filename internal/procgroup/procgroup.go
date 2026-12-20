package procgroup

import (
	"context"
	"os/exec"
	"time"
)

// Limits specifies OS process-group resource caps and cooperative yield behavior.
type Limits struct {
	Label       string
	CPUPercent  int
	MemoryMB    int
	GracePeriod time.Duration
	YieldFile   string
}

// Runner executes a command inside an OS-isolated process group (cgroups v2 on Linux,
// Job Objects on Windows) guaranteeing hard child-tree termination on preemption.
type Runner interface {
	Run(ctx context.Context, cmd *exec.Cmd, limits Limits, yieldCh <-chan struct{}) (yielded bool, err error)
}

// NewRunner returns the OS-specific process-group runner.
func NewRunner() Runner {
	return newOSRunner()
}

func defaultGrace(d time.Duration) time.Duration {
	if d <= 0 {
		return 5 * time.Second
	}
	return d
}
