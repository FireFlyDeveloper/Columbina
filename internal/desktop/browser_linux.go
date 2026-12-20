//go:build linux

package desktop

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// HideDetachedConsole is a no-op on Linux.
func HideDetachedConsole() {}

// AttachParentConsoleIfCLI is a no-op on Linux.
func AttachParentConsoleIfCLI() {}

// EnsureDesktopEntry installs a Terminal=false XDG application menu entry on Linux desktop sessions
// so users can launch Columbina directly from their app launcher without a terminal window.
func EnsureDesktopEntry(execPath string) {
	if execPath == "" || (os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == "") {
		return
	}
	dataHome := strings.TrimSpace(os.Getenv("XDG_DATA_HOME"))
	if dataHome == "" {
		home, err := os.UserHomeDir()
		if err != nil || home == "" {
			return
		}
		dataHome = filepath.Join(home, ".local", "share")
	}
	menuPath := filepath.Join(dataHome, "applications", "columbina.desktop")
	if err := os.MkdirAll(filepath.Dir(menuPath), 0o755); err != nil {
		return
	}
	content := fmt.Sprintf(`[Desktop Entry]
Type=Application
Name=Columbina
Comment=A LAN-First Pool of Consent-Based Compute
Exec="%s" app
Terminal=false
Categories=System;Network;Utility;
`, execPath)
	_ = os.WriteFile(menuPath, []byte(content), 0o644)
}

// OpenAppWindow opens url in a dedicated Chromium app-mode window when a desktop session is active,
// falling back to xdg-open. On headless servers without DISPLAY/WAYLAND_DISPLAY it is a silent no-op.
func OpenAppWindow(url string) error {
	if os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == "" {
		return nil
	}
	for _, bin := range []string{"chromium", "chromium-browser", "google-chrome", "brave-browser", "microsoft-edge"} {
		if path, err := exec.LookPath(bin); err == nil {
			if err := exec.Command(path, "--app="+url).Start(); err == nil {
				return nil
			}
		}
	}
	if path, err := exec.LookPath("xdg-open"); err == nil {
		return exec.Command(path, url).Start()
	}
	return nil
}
