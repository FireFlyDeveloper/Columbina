//go:build windows

package updater

import (
	"fmt"
	"os"
	"time"
)

func replaceExecutable(targetPath, stagedPath string) (string, error) {
	if _, err := os.Stat(targetPath); err != nil {
		return "", fmt.Errorf("stat target binary: %w", err)
	}
	backupPath := targetPath + ".prev"
	if err := os.Remove(backupPath); err != nil && !os.IsNotExist(err) {
		backupPath = fmt.Sprintf("%s.prev.%d", targetPath, time.Now().Unix())
	}
	// Windows allows renaming a running executable even though overwriting it directly fails.
	if err := os.Rename(targetPath, backupPath); err != nil {
		return "", fmt.Errorf("move running executable to backup: %w", err)
	}
	if err := os.Rename(stagedPath, targetPath); err != nil {
		_ = os.Rename(backupPath, targetPath)
		return "", fmt.Errorf("place updated executable: %w", err)
	}
	return backupPath, nil
}
