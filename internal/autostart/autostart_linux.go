//go:build linux

package autostart

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

func xdgConfigHome() string {
	if v := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); v != "" {
		return v
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config")
}

func xdgDataHome() string {
	if v := strings.TrimSpace(os.Getenv("XDG_DATA_HOME")); v != "" {
		return v
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share")
}

func xdgAutostartPath() string {
	return filepath.Join(xdgConfigHome(), "autostart", "columbina.desktop")
}

func xdgMenuPath() string {
	return filepath.Join(xdgDataHome(), "applications", "columbina.desktop")
}

func systemdUnitPath() string {
	return filepath.Join(xdgConfigHome(), "systemd", "user", "columbina.service")
}

func resolveLinuxMethod(method string) string {
	m := strings.ToLower(strings.TrimSpace(method))
	if m == "xdg" || m == "systemd" {
		return m
	}
	if os.Getenv("DISPLAY") != "" || os.Getenv("WAYLAND_DISPLAY") != "" {
		return "xdg"
	}
	if systemdUserAvailable() {
		return "systemd"
	}
	return "xdg"
}

func systemdUserAvailable() bool {
	if _, err := exec.LookPath("systemctl"); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return exec.CommandContext(ctx, "systemctl", "--user", "show-environment").Run() == nil
}

func checkOS(method string) (Status, error) {
	m := strings.ToLower(strings.TrimSpace(method))
	xdgPath := xdgAutostartPath()
	sysPath := systemdUnitPath()

	if m == "" || m == "auto" {
		if data, err := os.ReadFile(xdgPath); err == nil {
			return Status{
				Enabled:   true,
				Method:    "xdg",
				Path:      xdgPath,
				Command:   extractDesktopExec(string(data)),
				Supported: true,
				Details:   "XDG desktop autostart entry active",
			}, nil
		}
		if data, err := os.ReadFile(sysPath); err == nil {
			return Status{
				Enabled:   true,
				Method:    "systemd",
				Path:      sysPath,
				Command:   extractSystemdExec(string(data)),
				Supported: true,
				Details:   "systemd user service installed",
			}, nil
		}
		resolved := resolveLinuxMethod("auto")
		p := xdgPath
		details := "XDG desktop autostart ready"
		if resolved == "systemd" {
			p = sysPath
			details = "systemd user service ready"
		}
		return Status{Enabled: false, Method: resolved, Path: p, Supported: true, Details: details}, nil
	}

	if m == "systemd" {
		if data, err := os.ReadFile(sysPath); err == nil {
			return Status{
				Enabled:   true,
				Method:    "systemd",
				Path:      sysPath,
				Command:   extractSystemdExec(string(data)),
				Supported: true,
				Details:   "systemd user service installed",
			}, nil
		}
		return Status{Enabled: false, Method: "systemd", Path: sysPath, Supported: true, Details: "systemd user service not installed"}, nil
	}

	if data, err := os.ReadFile(xdgPath); err == nil {
		return Status{
			Enabled:   true,
			Method:    "xdg",
			Path:      xdgPath,
			Command:   extractDesktopExec(string(data)),
			Supported: true,
			Details:   "XDG desktop autostart entry active",
		}, nil
	}
	return Status{Enabled: false, Method: "xdg", Path: xdgPath, Supported: true, Details: "XDG desktop autostart entry not present"}, nil
}

func enableOS(execPath, method string) (Status, error) {
	chosen := resolveLinuxMethod(method)
	if chosen == "systemd" {
		unitPath := systemdUnitPath()
		if err := os.MkdirAll(filepath.Dir(unitPath), 0o755); err != nil {
			return Status{Method: "systemd", Supported: true}, err
		}
		execCmd := fmt.Sprintf("%q app --minimized --no-browser", execPath)
		unit := fmt.Sprintf(`[Unit]
Description=Columbina LAN-First Consent-Based Compute Pool
After=network-online.target

[Service]
Type=simple
ExecStart=%s
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
`, execCmd)
		if err := os.WriteFile(unitPath, []byte(unit), 0o644); err != nil {
			return Status{Method: "systemd", Supported: true}, err
		}
		details := "systemd user unit written"
		if _, err := exec.LookPath("systemctl"); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = exec.CommandContext(ctx, "systemctl", "--user", "daemon-reload").Run()
			if err := exec.CommandContext(ctx, "systemctl", "--user", "enable", "columbina.service").Run(); err == nil {
				details = "systemd user service enabled on boot/login"
			}
			cancel()
		}
		return Status{
			Enabled:   true,
			Method:    "systemd",
			Path:      unitPath,
			Command:   execCmd,
			Supported: true,
			Details:   details,
		}, nil
	}

	// XDG autostart + desktop menu entry.
	autoPath := xdgAutostartPath()
	if err := os.MkdirAll(filepath.Dir(autoPath), 0o755); err != nil {
		return Status{Method: "xdg", Supported: true}, err
	}
	execCmd := fmt.Sprintf("\"%s\" app --minimized", execPath)
	autoDesktop := fmt.Sprintf(`[Desktop Entry]
Type=Application
Name=Columbina
Comment=A LAN-First Pool of Consent-Based Compute
Exec=%s
Icon=columbina
Terminal=false
X-GNOME-Autostart-enabled=true
Categories=System;Network;Utility;
`, execCmd)
	if err := os.WriteFile(autoPath, []byte(autoDesktop), 0o644); err != nil {
		return Status{Method: "xdg", Supported: true}, err
	}

	menuPath := xdgMenuPath()
	if err := os.MkdirAll(filepath.Dir(menuPath), 0o755); err == nil {
		menuDesktop := fmt.Sprintf(`[Desktop Entry]
Type=Application
Name=Columbina
Comment=A LAN-First Pool of Consent-Based Compute
Exec="%s" app
Icon=columbina
Terminal=false
Categories=System;Network;Utility;
`, execPath)
		_ = os.WriteFile(menuPath, []byte(menuDesktop), 0o644)
	}

	return Status{
		Enabled:   true,
		Method:    "xdg",
		Path:      autoPath,
		Command:   execCmd,
		Supported: true,
		Details:   "XDG autostart entry created (also added to applications menu)",
	}, nil
}

func disableOS(method string) (Status, error) {
	m := strings.ToLower(strings.TrimSpace(method))
	if m == "" || m == "auto" || m == "xdg" {
		_ = os.Remove(xdgAutostartPath())
	}
	if m == "" || m == "auto" || m == "systemd" {
		if _, err := exec.LookPath("systemctl"); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = exec.CommandContext(ctx, "systemctl", "--user", "disable", "columbina.service").Run()
			cancel()
		}
		_ = os.Remove(systemdUnitPath())
	}
	return checkOS(method)
}

func extractDesktopExec(content string) string {
	for _, line := range strings.Split(content, "\n") {
		if strings.HasPrefix(line, "Exec=") {
			return strings.TrimSpace(strings.TrimPrefix(line, "Exec="))
		}
	}
	return ""
}

func extractSystemdExec(content string) string {
	for _, line := range strings.Split(content, "\n") {
		if strings.HasPrefix(line, "ExecStart=") {
			return strings.TrimSpace(strings.TrimPrefix(line, "ExecStart="))
		}
	}
	return ""
}
