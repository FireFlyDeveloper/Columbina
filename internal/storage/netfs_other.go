//go:build !linux && !windows

package storage

// IsNetworkFilesystem returns false on unsupported platforms.
func IsNetworkFilesystem(path string) (bool, string, error) {
	return false, "unknown", nil
}
