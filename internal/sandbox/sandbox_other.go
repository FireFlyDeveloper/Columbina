//go:build !linux && !windows

package sandbox

import (
	"os/exec"
	"strings"
)

func detectOSBackends() []string { return nil }

func prepareOS(cfg Config) (*PreparedCommand, error) {
	if strings.EqualFold(cfg.Profile, ProfileStrict) {
		return nil, ErrNoSandboxAvailable
	}
	cmd := exec.Command(cfg.Command[0], cfg.Command[1:]...)
	cmd.Dir = cfg.WorkDir
	cmd.Env = cfg.Env
	return &PreparedCommand{Backend: "none", Cmd: cmd, Cleanup: func() {}}, nil
}
