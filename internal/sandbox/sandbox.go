package sandbox

import (
	"errors"
	"os/exec"
)

const (
	ProfileStrict   = "strict"
	ProfileStandard = "standard"
	ProfileNone     = "none"
)

// ErrNoSandboxAvailable is returned when strict sandboxing is requested and no backend works (fail-closed).
var ErrNoSandboxAvailable = errors.New("strict sandbox required but no isolation backend is available")

// Config describes how a command should be sandboxed on the worker host.
type Config struct {
	Profile               string
	PreferredBackend      string
	WorkDir               string
	StagingDir            string
	AllowNetwork          bool
	Command               []string
	Env                   []string
	RestrictedWindowsUser string
}

// PreparedCommand holds an executable command wrapped in the chosen sandbox backend along with a cleanup func.
type PreparedCommand struct {
	Backend string
	Cmd     *exec.Cmd
	Cleanup func()
}

// DetectBackends probes available OS sandbox backends with strict timeouts.
func DetectBackends() []string {
	return detectOSBackends()
}

// Prepare builds a sandboxed exec.Cmd according to cfg. Strictly fails closed when Profile == "strict".
func Prepare(cfg Config) (*PreparedCommand, error) {
	if len(cfg.Command) == 0 {
		return nil, errors.New("empty command")
	}
	return prepareOS(cfg)
}
