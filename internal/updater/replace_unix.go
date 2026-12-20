//go:build !windows

package updater

import (
	"fmt"
	"os"
)

func replaceExecutable(targetPath, stagedPath string) (string, error) {
	targetStat, err := os.Stat(targetPath)
	if err != nil {
		return "", fmt.Errorf("stat target binary: %w", err)
	}
	backupPath := targetPath + ".prev"
	if err := copyFile(targetPath, backupPath, targetStat.Mode().Perm()); err != nil {
		return "", fmt.Errorf("backup existing binary: %w", err)
	}
	if err := os.Chmod(stagedPath, targetStat.Mode().Perm()|0o755); err != nil {
		return "", fmt.Errorf("chmod staged binary: %w", err)
	}
	if err := os.Rename(stagedPath, targetPath); err != nil {
		return "", fmt.Errorf("atomic swap binary: %w", err)
	}
	return backupPath, nil
}
