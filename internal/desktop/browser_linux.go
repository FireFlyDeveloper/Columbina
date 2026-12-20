//go:build linux

package desktop

import (
	"os"
	"os/exec"
)

// HideDetachedConsole is a no-op on Linux.
func HideDetachedConsole() {}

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
