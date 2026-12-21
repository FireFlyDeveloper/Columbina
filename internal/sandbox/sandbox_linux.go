//go:build linux

package sandbox

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var (
	backendCacheMu   sync.Mutex
	backendCache     []string
	backendCacheTime time.Time
)

func detectOSBackends() []string {
	backendCacheMu.Lock()
	if len(backendCache) > 0 && time.Since(backendCacheTime) < 30*time.Second {
		cp := make([]string, len(backendCache))
		copy(cp, backendCache)
		backendCacheMu.Unlock()
		return cp
	}
	backendCacheMu.Unlock()

	var backends []string
	if probeUnshare() {
		backends = append(backends, "linux_namespace")
	}
	if probeDaemon("podman", "info") {
		backends = append(backends, "podman")
	}
	if probeDaemon("docker", "info") {
		backends = append(backends, "docker")
	}

	backendCacheMu.Lock()
	backendCache = make([]string, len(backends))
	copy(backendCache, backends)
	backendCacheTime = time.Now()
	backendCacheMu.Unlock()
	return backends
}

func probeDaemon(bin string, arg string) bool {
	if _, err := exec.LookPath(bin); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, arg)
	return cmd.Run() == nil
}

func probeUnshare() bool {
	if _, err := exec.LookPath("unshare"); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "unshare", "--user", "--map-root-user", "--mount", "--pid", "--fork", "true")
	return cmd.Run() == nil
}

func prepareOS(cfg Config) (*PreparedCommand, error) {
	profile := strings.ToLower(strings.TrimSpace(cfg.Profile))
	if profile == "" {
		profile = ProfileStrict
	}
	if profile == ProfileNone {
		cmd := exec.Command(cfg.Command[0], cfg.Command[1:]...)
		cmd.Dir = cfg.WorkDir
		cmd.Env = scrubbedEnv(cfg.Env, cfg.WorkDir)
		return &PreparedCommand{Backend: "none", Cmd: cmd, Cleanup: func() {}}, nil
	}

	backends := detectOSBackends()
	chosen := ""
	if cfg.PreferredBackend != "" {
		for _, b := range backends {
			if strings.EqualFold(b, cfg.PreferredBackend) {
				chosen = b
				break
			}
		}
	}
	if chosen == "" && len(backends) > 0 {
		// Prefer unprivileged rootless isolation (podman or linux_namespace) over rootful docker.
		chosen = backends[0]
		if envBackend := strings.TrimSpace(os.Getenv("COLUMBINA_SANDBOX_BACKEND")); envBackend != "" {
			for _, b := range backends {
				if strings.EqualFold(b, envBackend) {
					chosen = b
					break
				}
			}
		} else {
			for _, b := range backends {
				if b == "podman" {
					chosen = b
					break
				}
			}
		}
	}

	if chosen == "" {
		if profile == ProfileStrict {
			return nil, ErrNoSandboxAvailable
		}
		cmd := exec.Command(cfg.Command[0], cfg.Command[1:]...)
		cmd.Dir = cfg.WorkDir
		cmd.Env = scrubbedEnv(cfg.Env, cfg.WorkDir)
		return &PreparedCommand{Backend: "none", Cmd: cmd, Cleanup: func() {}}, nil
	}

	switch chosen {
	case "podman", "docker":
		return prepareContainer(chosen, cfg)
	case "linux_namespace":
		return prepareNamespace(cfg)
	default:
		return nil, fmt.Errorf("%w: unsupported backend %q", ErrNoSandboxAvailable, chosen)
	}
}

func prepareContainer(bin string, cfg Config) (*PreparedCommand, error) {
	workAbs, err := filepath.Abs(cfg.WorkDir)
	if err != nil {
		return nil, err
	}
	stageAbs, err := filepath.Abs(cfg.StagingDir)
	if err != nil {
		return nil, err
	}
	args := []string{
		"run", "--rm",
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges",
		"-v", workAbs + ":/workspace:rw",
		"-v", stageAbs + ":/staging:rw",
		"-w", "/workspace",
		"-e", "HOME=/tmp/sandbox",
		"-e", "TMPDIR=/tmp",
		"-e", "GOCACHE=/tmp/go-build",
		"-e", "GOPATH=/tmp/gopath",
	}
	if !cfg.AllowNetwork {
		args = append(args, "--network=none")
	}
	for _, kv := range cfg.Env {
		args = append(args, "-e", kv)
	}
	image := os.Getenv("COLUMBINA_SANDBOX_IMAGE")
	if image == "" {
		image = "golang:1.24"
	}
	args = append(args, image)
	args = append(args, cfg.Command...)

	cmd := exec.Command(bin, args...)
	return &PreparedCommand{Backend: bin, Cmd: cmd, Cleanup: func() {}}, nil
}

func prepareNamespace(cfg Config) (*PreparedCommand, error) {
	workAbs, err := filepath.Abs(cfg.WorkDir)
	if err != nil {
		return nil, err
	}
	stageAbs, err := filepath.Abs(cfg.StagingDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(workAbs, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(stageAbs, 0o755); err != nil {
		return nil, err
	}
	rootMount, err := os.MkdirTemp("", "columbina-sb-*")
	if err != nil {
		return nil, fmt.Errorf("create sandbox mountpoint: %w", err)
	}
	cleanup := func() {
		_ = os.RemoveAll(rootMount)
	}

	allowNetFlag := "0"
	if cfg.AllowNetwork {
		allowNetFlag = "1"
	}
	modProxyDir := ""
	if modCache := strings.TrimSpace(os.Getenv("COLUMBINA_SANDBOX_GOMODCACHE")); modCache != "" {
		cand := filepath.Join(modCache, "cache", "download")
		if info, err := os.Stat(cand); err == nil && info.IsDir() {
			modProxyDir = cand
		}
	}

	// Bootstrap executes inside unprivileged user/mount/pid/(net) namespaces and pivots into a minimal tmpfs root.
	// Host /root, /home, ~/.ssh, /var, /mnt, and .env files are completely absent after pivot_root.
	bootstrap := `set -e
SBROOT="$1"
WORKDIR="$2"
STAGINGDIR="$3"
ALLOW_NET="$4"
MODPROXYDIR="$5"
shift 5
mount -t tmpfs tmpfs "$SBROOT"
mkdir -p "$SBROOT/old_root" "$SBROOT/proc" "$SBROOT/tmp" "$SBROOT/workspace" "$SBROOT/staging" "$SBROOT/home/sandbox" "$SBROOT/dev" "$SBROOT/etc"
for d in usr bin sbin lib lib64; do
  if [ -d "/$d" ]; then
    mkdir -p "$SBROOT/$d"
    mount --rbind "/$d" "$SBROOT/$d"
    mount -o remount,ro,bind "$SBROOT/$d" 2>/dev/null || true
  fi
done
for f in null zero urandom random; do
  if [ -e "/dev/$f" ]; then
    touch "$SBROOT/dev/$f"
    mount --bind "/dev/$f" "$SBROOT/dev/$f"
  fi
done
for f in passwd group hosts nsswitch.conf resolv.conf; do
  if [ -f "/etc/$f" ]; then
    touch "$SBROOT/etc/$f"
    mount --bind "/etc/$f" "$SBROOT/etc/$f"
  fi
done
for d in /etc/ssl /etc/alternatives; do
  if [ -d "$d" ]; then
    mkdir -p "$SBROOT$d"
    mount --rbind "$d" "$SBROOT$d"
    mount -o remount,ro,bind "$SBROOT$d" 2>/dev/null || true
  fi
done
if [ -n "$MODPROXYDIR" ] && [ -d "$MODPROXYDIR" ]; then
  mkdir -p "$SBROOT/gomodproxy"
  mount --rbind "$MODPROXYDIR" "$SBROOT/gomodproxy"
  mount -o remount,ro,bind "$SBROOT/gomodproxy" 2>/dev/null || true
fi
mount --bind "$WORKDIR" "$SBROOT/workspace"
mount --bind "$STAGINGDIR" "$SBROOT/staging"
mount --bind /proc "$SBROOT/proc"
cd "$SBROOT"
pivot_root . old_root
umount -l /old_root
rmdir /old_root
cd /workspace
export HOME=/home/sandbox
export TMPDIR=/tmp
export GOCACHE=/tmp/go-build
export GOPATH=/tmp/gopath
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
if [ "$ALLOW_NET" = "0" ]; then
  if command -v ip >/dev/null 2>&1; then
    ip link set lo up 2>/dev/null || true
  elif command -v ifconfig >/dev/null 2>&1; then
    ifconfig lo 127.0.0.1 up 2>/dev/null || true
  fi
fi
if [ -d /gomodproxy ]; then
  if [ "$ALLOW_NET" = "0" ]; then
    export GOPROXY="file:///gomodproxy,off"
    export GOSUMDB=off
  else
    export GOPROXY="file:///gomodproxy,https://proxy.golang.org,direct"
  fi
fi
mkdir -p "$GOCACHE" "$GOPATH"
exec "$@"
`

	args := []string{"--user", "--map-root-user", "--mount", "--pid"}
	if !cfg.AllowNetwork {
		args = append(args, "--net")
	}
	args = append(args, "--fork", "--mount-proc", "/bin/sh", "-c", bootstrap, "columbina-sb", rootMount, workAbs, stageAbs, allowNetFlag, modProxyDir)
	args = append(args, cfg.Command...)

	cmd := exec.Command("unshare", args...)
	// Scrub host environment so tokens/secrets never leak into the sandboxed child.
	cmd.Env = scrubbedEnv(cfg.Env, "/workspace")
	return &PreparedCommand{
		Backend: "linux_namespace",
		Cmd:     cmd,
		Cleanup: cleanup,
	}, nil
}

func scrubbedEnv(extra []string, _ string) []string {
	env := []string{
		"HOME=/home/sandbox",
		"TMPDIR=/tmp",
		"GOCACHE=/tmp/go-build",
		"GOPATH=/tmp/gopath",
		"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		"LANG=C.UTF-8",
	}
	env = append(env, extra...)
	return env
}
