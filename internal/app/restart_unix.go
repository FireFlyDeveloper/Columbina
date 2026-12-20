//go:build !windows

package app

import (
	"os/exec"
)

func spawnRestartedApp(exePath string, opts Options) error {
	args := []string{
		"app",
		"--data-dir", opts.DataDir,
		"--listen", opts.ListenAddr,
		"--no-browser",
	}
	if opts.Minimized {
		args = append(args, "--minimized")
	}
	cmd := exec.Command(exePath, args...)
	return cmd.Start()
}
