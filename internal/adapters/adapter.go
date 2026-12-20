package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"columbina/internal/cache"
	"columbina/internal/procgroup"
	"columbina/internal/storage"
	"columbina/internal/types"
)

// ErrYielded indicates cooperative or preempted yield by the host owner.
var ErrYielded = errors.New("workload yielded to local owner")

// ExecutionContext provides isolated paths, OS adapters, and callbacks to a workload adapter.
type ExecutionContext struct {
	Job                   types.Job
	Lease                 types.Lease
	WorkDir               string
	StagingDir            string // default staging dir (or overridden to shared mount staging dir for shared_storage jobs)
	YieldFile             string
	YieldCh               <-chan struct{}
	PathMapper            *storage.PathMapper
	ModelCache            *cache.LRUCache
	ProcRunner            procgroup.Runner
	Limits                procgroup.Limits
	RestrictedWindowsUser string
	LogFunc               func(stream, line string)
	CheckpointFunc        func(cp json.RawMessage) error
	ProgressFunc          func(pct int)
}

func (e *ExecutionContext) logf(stream, format string, args ...any) {
	if e.LogFunc != nil {
		e.LogFunc(stream, fmt.Sprintf(format, args...))
	}
}

func (e *ExecutionContext) yielded() bool {
	select {
	case <-e.YieldCh:
		return true
	default:
		return false
	}
}

func (e *ExecutionContext) saveCheckpoint(cp any) error {
	b, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	if e.CheckpointFunc != nil {
		return e.CheckpointFunc(json.RawMessage(b))
	}
	return nil
}

// RunResult returns the lease-scoped staging manifest and any final checkpoint.
type RunResult struct {
	Manifest   *types.OutputManifest
	StagingDir string // actual staging dir containing manifest entries
	Checkpoint json.RawMessage
	Yielded    bool
}

// Adapter defines the contract implemented by each Columbina workload family.
type Adapter interface {
	Name() string
	Family() types.WorkloadFamily
	DefaultRequirements(spec json.RawMessage) (types.JobRequirements, error)
	RetryPolicy() types.RetryPolicy
	SandboxProfile() string
	Run(ctx context.Context, execCtx *ExecutionContext) (*RunResult, error)
}

// Registry holds all five Columbina workload adapters keyed by adapter name or family.
type Registry struct {
	mu       sync.RWMutex
	adapters map[string]Adapter
}

// NewDefaultRegistry constructs a Registry preloaded with all five workload adapters.
func NewDefaultRegistry() *Registry {
	r := &Registry{adapters: make(map[string]Adapter)}
	r.Register(&CIAdapter{})
	r.Register(&AIAdapter{})
	r.Register(&MediaAdapter{})
	r.Register(&DataBatchAdapter{})
	r.Register(&LargeFilesAdapter{})
	return r
}

// Register adds an adapter under its name (and family if distinct).
func (r *Registry) Register(a Adapter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.adapters[a.Name()] = a
	r.adapters[string(a.Family())] = a
}

// Get returns the adapter registered under name.
func (r *Registry) Get(name string) (Adapter, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.adapters[name]
	return a, ok
}

func ensureDir(dir string) error {
	return os.MkdirAll(dir, 0o755)
}

func copyDirRecursive(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		mode := os.FileMode(0o644)
		if err == nil {
			mode = info.Mode().Perm()
		}
		return os.WriteFile(target, data, mode)
	})
}

func appendLineWriter(stream string, logFn func(string, string)) *lineBufferWriter {
	return &lineBufferWriter{stream: stream, fn: logFn}
}

type lineBufferWriter struct {
	mu     sync.Mutex
	stream string
	fn     func(string, string)
	buf    []byte
}

func (w *lineBufferWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	for {
		idx := -1
		for i, b := range w.buf {
			if b == '\n' {
				idx = i
				break
			}
		}
		if idx < 0 {
			break
		}
		line := string(w.buf[:idx])
		w.buf = w.buf[idx+1:]
		if w.fn != nil && line != "" {
			w.fn(w.stream, line)
		}
	}
	return len(p), nil
}

func (w *lineBufferWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.buf) > 0 && w.fn != nil {
		w.fn(w.stream, string(w.buf))
	}
	w.buf = nil
}

func resolveSharedMountStaging(mapper *storage.PathMapper, outputSharePath, jobID string, leaseID int64) (stagingDir, stagingLogical, destLocal string, err error) {
	mountName, destPath, rel, err := mapper.Resolve(outputSharePath)
	if err != nil {
		return "", "", "", err
	}
	root, _ := mapper.MountRoot(mountName)
	stagingDir = storage.StagingDir(root, jobID, leaseID)
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return "", "", "", err
	}
	stagingLogical = fmt.Sprintf("share://%s/%s", mountName, storage.StagingRelPath(jobID, leaseID))
	_ = rel
	return stagingDir, stagingLogical, destPath, nil
}

func sleepOrYield(ctx context.Context, yieldCh <-chan struct{}, d time.Duration) bool {
	if d <= 0 {
		return false
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-yieldCh:
		return true
	case <-ctx.Done():
		return true
	case <-t.C:
		return false
	}
}
