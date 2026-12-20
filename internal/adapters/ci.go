package adapters

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"columbina/internal/sandbox"
	"columbina/internal/storage"
	"columbina/internal/types"
)

// CISpec defines the payload for a sandboxed CI / Dev job.
type CISpec struct {
	RepoPath       string            `json:"repo_path,omitempty"`
	RepoArchiveB64 string            `json:"repo_archive_b64,omitempty"`
	Command        []string          `json:"command"`
	Env            map[string]string `json:"env,omitempty"`
	ArtifactGlobs  []string          `json:"artifact_globs,omitempty"`
	AllowNetwork   bool              `json:"allow_network,omitempty"`
}

// CIAdapter runs unit tests, builds, linting, and packaging inside strict OS sandboxing.
type CIAdapter struct{}

func (a *CIAdapter) Name() string                  { return string(types.FamilyCIDev) }
func (a *CIAdapter) Family() types.WorkloadFamily  { return types.FamilyCIDev }
func (a *CIAdapter) SandboxProfile() string        { return sandbox.ProfileStrict }
func (a *CIAdapter) RetryPolicy() types.RetryPolicy {
	return types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: false, MaxRetries: 2, LeaseDurationSec: 180}
}

func (a *CIAdapter) DefaultRequirements(spec json.RawMessage) (types.JobRequirements, error) {
	var s CISpec
	if len(spec) > 0 {
		if err := json.Unmarshal(spec, &s); err != nil {
			return types.JobRequirements{}, err
		}
	}
	req := types.JobRequirements{
		SandboxProfile: sandbox.ProfileStrict,
	}
	if len(s.Command) > 0 {
		bin := filepath.Base(s.Command[0])
		if bin == "go" || bin == "python3" || bin == "node" {
			req.RequiredRuntimes = []string{bin}
		}
	}
	return req, nil
}

func (a *CIAdapter) Run(ctx context.Context, ec *ExecutionContext) (*RunResult, error) {
	var spec CISpec
	if err := json.Unmarshal(ec.Job.Spec, &spec); err != nil {
		return nil, fmt.Errorf("parse CI spec: %w", err)
	}
	if len(spec.Command) == 0 {
		return nil, errors.New("CI job requires non-empty command")
	}
	if err := ensureDir(ec.WorkDir); err != nil {
		return nil, err
	}
	if err := ensureDir(ec.StagingDir); err != nil {
		return nil, err
	}

	// Stage repo source into isolated WorkDir.
	if spec.RepoArchiveB64 != "" {
		if err := extractTarGzB64(spec.RepoArchiveB64, ec.WorkDir); err != nil {
			return nil, fmt.Errorf("extract repo archive: %w", err)
		}
	} else if spec.RepoPath != "" {
		if err := copyDirRecursive(spec.RepoPath, ec.WorkDir); err != nil {
			return nil, fmt.Errorf("copy repo path %q: %w", spec.RepoPath, err)
		}
	}

	env := make([]string, 0, len(spec.Env))
	for k, v := range spec.Env {
		env = append(env, k+"="+v)
	}
	if ec.YieldFile != "" {
		env = append(env, "COLUMBINA_YIELD_FILE=/staging/.yield")
	}

	profile := ec.Job.Requirements.SandboxProfile
	if profile == "" {
		profile = sandbox.ProfileStrict
	}
	prep, err := sandbox.Prepare(sandbox.Config{
		Profile:               profile,
		WorkDir:               ec.WorkDir,
		StagingDir:            ec.StagingDir,
		AllowNetwork:          spec.AllowNetwork,
		Command:               spec.Command,
		Env:                   env,
		RestrictedWindowsUser: ec.RestrictedWindowsUser,
	})
	if err != nil {
		return nil, fmt.Errorf("prepare CI sandbox: %w", err)
	}
	defer prep.Cleanup()

	ec.logf("stdout", "starting CI command in sandbox backend=%s", prep.Backend)

	var outBuf bytes.Buffer
	stdoutW := appendLineWriter("stdout", ec.LogFunc)
	stderrW := appendLineWriter("stderr", ec.LogFunc)
	prep.Cmd.Stdout = io.MultiWriter(&outBuf, stdoutW)
	prep.Cmd.Stderr = io.MultiWriter(&outBuf, stderrW)

	limits := ec.Limits
	limits.Label = fmt.Sprintf("ci_%s_%d", ec.Job.ID, ec.Lease.ID)
	limits.YieldFile = filepath.Join(ec.StagingDir, ".yield")

	yielded, runErr := ec.ProcRunner.Run(ctx, prep.Cmd, limits, ec.YieldCh)
	stdoutW.Flush()
	stderrW.Flush()

	// Remove internal yield sentinel file before building manifest.
	_ = os.Remove(filepath.Join(ec.StagingDir, ".yield"))

	// Write combined CI output log as a small artifact.
	_ = os.WriteFile(filepath.Join(ec.StagingDir, "ci-output.log"), outBuf.Bytes(), 0o644)

	if yielded {
		return &RunResult{Yielded: true, StagingDir: ec.StagingDir}, ErrYielded
	}
	if runErr != nil {
		return nil, fmt.Errorf("CI command failed (backend=%s): %w\n%s", prep.Backend, runErr, truncate(outBuf.String(), 4096))
	}

	// Copy any explicitly requested small artifacts from WorkDir -> StagingDir.
	for _, glob := range spec.ArtifactGlobs {
		matches, _ := filepath.Glob(filepath.Join(ec.WorkDir, glob))
		for _, m := range matches {
			rel, rErr := filepath.Rel(ec.WorkDir, m)
			if rErr != nil || strings.HasPrefix(rel, "..") {
				continue
			}
			st, sErr := os.Stat(m)
			if sErr != nil || st.IsDir() {
				continue
			}
			dst := filepath.Join(ec.StagingDir, rel)
			_ = os.MkdirAll(filepath.Dir(dst), 0o755)
			if data, err := os.ReadFile(m); err == nil {
				_ = os.WriteFile(dst, data, 0o644)
			}
		}
	}

	manifest, err := storage.BuildManifest(ec.Job.ID, ec.Lease.ID, ec.StagingDir, "small_http", "", "")
	if err != nil {
		return nil, err
	}
	if ec.ProgressFunc != nil {
		ec.ProgressFunc(100)
	}
	return &RunResult{Manifest: manifest, StagingDir: ec.StagingDir}, nil
}

func extractTarGzB64(b64, destDir string) error {
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return err
	}
	gr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		clean := filepath.Clean(hdr.Name)
		if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
			return fmt.Errorf("archive entry escapes workspace: %s", hdr.Name)
		}
		target := filepath.Join(absDest, clean)
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(hdr.Mode)&0o755)
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, io.LimitReader(tr, 50*1024*1024)); err != nil {
				f.Close()
				return err
			}
			if err := f.Close(); err != nil {
				return err
			}
		}
	}
	return nil
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[len(s)-max:]
}
