//go:build linux

package storage

import (
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

const (
	fsTypeNFS  = 0x6969
	fsTypeCIFS = 0xFF534D42
	fsTypeSMB2 = 0xFE534D42
	fsTypeSMB  = 0x517B
	fsType9P   = 0x01021997
)

// IsNetworkFilesystem reports whether path (or its nearest existing ancestor)
// resides on a network filesystem where SQLite WAL locking is unsafe.
func IsNetworkFilesystem(path string) (bool, string, error) {
	cur := filepath.Clean(path)
	for {
		_, err := os.Stat(cur)
		if err == nil {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	var st unix.Statfs_t
	if err := unix.Statfs(cur, &st); err != nil {
		return false, "", err
	}
	switch uint64(st.Type) {
	case fsTypeNFS:
		return true, "nfs", nil
	case fsTypeCIFS:
		return true, "cifs", nil
	case fsTypeSMB2:
		return true, "smb2", nil
	case fsTypeSMB:
		return true, "smb", nil
	case fsType9P:
		return true, "9p", nil
	default:
		return false, "local", nil
	}
}
