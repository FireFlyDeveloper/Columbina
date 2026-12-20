//go:build !linux && !windows

package desktop

// HideDetachedConsole is a no-op on unsupported platforms.
func HideDetachedConsole() {}

// AttachParentConsoleIfCLI is a no-op on unsupported platforms.
func AttachParentConsoleIfCLI() {}

// EnsureDesktopEntry is a no-op on unsupported platforms.
func EnsureDesktopEntry(_ string) {}

// OpenAppWindow is a no-op on unsupported platforms.
func OpenAppWindow(_ string) error { return nil }
