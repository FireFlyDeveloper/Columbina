package autostart

import (
	"os"
	"path/filepath"
)

// Status describes the current run-on-boot configuration for Columbina.
type Status struct {
	Enabled   bool   `json:"enabled"`
	Method    string `json:"method"` // windows_registry, xdg, systemd, unsupported
	Path      string `json:"path,omitempty"`
	Command   string `json:"command,omitempty"`
	Supported bool   `json:"supported"`
	Details   string `json:"details,omitempty"`
}

// ExecutablePath returns the resolved absolute path to the currently running Columbina binary.
func ExecutablePath() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	if resolved, rErr := filepath.EvalSymlinks(exe); rErr == nil {
		return resolved, nil
	}
	return filepath.Abs(exe)
}

// Check inspects whether Columbina is registered to launch on boot/login.
// method can be "" / "auto", "xdg", or "systemd" (Linux).
func Check(method string) (Status, error) {
	return checkOS(method)
}

// Enable registers execPath to start Columbina on boot/login using method ("" / "auto" picks OS default).
func Enable(execPath, method string) (Status, error) {
	if execPath == "" {
		var err error
		execPath, err = ExecutablePath()
		if err != nil {
			return Status{}, err
		}
	}
	return enableOS(execPath, method)
}

// Disable removes Columbina's run-on-boot registration for method ("" / "auto" removes all known entries).
func Disable(method string) (Status, error) {
	return disableOS(method)
}
