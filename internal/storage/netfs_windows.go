//go:build windows

package storage

import (
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

// IsNetworkFilesystem detects UNC paths and DRIVE_REMOTE mapped drives on Windows.
func IsNetworkFilesystem(path string) (bool, string, error) {
	cleaned := filepath.Clean(path)
	if strings.HasPrefix(cleaned, `\\`) {
		return true, "unc", nil
	}
	vol := filepath.VolumeName(cleaned)
	if vol == "" {
		return false, "local", nil
	}
	root := vol + `\`
	ptr, err := windows.UTF16PtrFromString(root)
	if err != nil {
		return false, "", err
	}
	driveType := windows.GetDriveType(ptr)
	if driveType == windows.DRIVE_REMOTE {
		return true, "smb_remote_drive", nil
	}
	return false, "local", nil
}
