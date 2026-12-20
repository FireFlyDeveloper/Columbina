//go:build !linux && !windows

package desktop

// HideDetachedConsole is a no-op on unsupported platforms.
func HideDetachedConsole() {}

// OpenAppWindow is a no-op on unsupported platforms.
func OpenAppWindow(_ string) error { return nil }
