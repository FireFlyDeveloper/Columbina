//go:build windows

package app

import (
	"os/exec"
	"syscall"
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
	if opts.NoTray {
		args = append(args, "--no-tray")
	}
	cmd := exec.Command(exePath, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
	return cmd.Start()
}
