package adapters

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"columbina/internal/storage"
	"columbina/internal/types"
)

// AISpec defines the payload for batch inference, embeddings, and evaluation runs.
type AISpec struct {
	ModelID          string   `json:"model_id"`
	ModelSharePath   string   `json:"model_share_path,omitempty"`
	InputSharePath   string   `json:"input_share_path,omitempty"`
	OutputSharePath  string   `json:"output_share_path,omitempty"`
	BatchItems       []string `json:"batch_items,omitempty"`
	Command          []string `json:"command,omitempty"`
	RequireGPU       bool     `json:"require_gpu,omitempty"`
	MinVRAMMB        int      `json:"min_vram_mb,omitempty"`
	ChunkSize        int      `json:"chunk_size,omitempty"`
	SimulateDelayMS  int      `json:"simulate_delay_ms,omitempty"`
}

type aiCheckpoint struct {
	ModelID        string         `json:"model_id"`
	LastIndex      int            `json:"last_index"`
	TotalItems     int            `json:"total_items"`
	PartialResults []aiResultItem `json:"partial_results"`
}

type aiResultItem struct {
	Index  int    `json:"index"`
	Input  string `json:"input"`
	Digest string `json:"digest"`
}

// AIAdapter handles batch inference/embedding/evaluation jobs with LRU model caching and chunk checkpoints.
type AIAdapter struct{}

func (a *AIAdapter) Name() string                 { return string(types.FamilyAI) }
func (a *AIAdapter) Family() types.WorkloadFamily { return types.FamilyAI }
func (a *AIAdapter) SandboxProfile() string       { return "standard" }
func (a *AIAdapter) RetryPolicy() types.RetryPolicy {
	return types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 3, LeaseDurationSec: 300}
}

func (a *AIAdapter) DefaultRequirements(spec json.RawMessage) (types.JobRequirements, error) {
	var s AISpec
	if len(spec) > 0 {
		if err := json.Unmarshal(spec, &s); err != nil {
			return types.JobRequirements{}, err
		}
	}
	req := types.JobRequirements{
		RequireGPU: s.RequireGPU,
		MinVRAMMB:  s.MinVRAMMB,
	}
	mounts := map[string]struct{}{}
	for _, p := range []string{s.ModelSharePath, s.InputSharePath, s.OutputSharePath} {
		if p == "" {
			continue
		}
		if m, _, err := storage.ParseLogicalURI(p); err == nil {
			mounts[m] = struct{}{}
		}
	}
	for m := range mounts {
		req.RequiredMounts = append(req.RequiredMounts, m)
	}
	if len(s.Command) > 0 {
		req.RequiredRuntimes = []string{filepath.Base(s.Command[0])}
	}
	return req, nil
}

func (a *AIAdapter) Run(ctx context.Context, ec *ExecutionContext) (*RunResult, error) {
	var spec AISpec
	if err := json.Unmarshal(ec.Job.Spec, &spec); err != nil {
		return nil, fmt.Errorf("parse AI spec: %w", err)
	}
	if spec.ChunkSize <= 0 {
		spec.ChunkSize = 1
	}

	// Resolve model from local LRU cache or fetch from shared storage under hard quota.
	var cachedModelPath string
	if spec.ModelID != "" {
		if ec.ModelCache != nil {
			if p, ok := ec.ModelCache.Get(spec.ModelID); ok {
				cachedModelPath = p
				ec.logf("stdout", "AI model %q cache HIT (%s)", spec.ModelID, p)
			}
		}
		if cachedModelPath == "" && spec.ModelSharePath != "" {
			_, localModel, _, err := ec.PathMapper.Resolve(spec.ModelSharePath)
			if err != nil {
				return nil, fmt.Errorf("resolve model share path: %w", err)
			}
			if ec.ModelCache != nil {
				p, err := ec.ModelCache.Put(spec.ModelID, localModel)
				if err != nil {
					return nil, fmt.Errorf("cache model %q under LRU quota: %w", spec.ModelID, err)
				}
				cachedModelPath = p
				ec.logf("stdout", "AI model %q cached locally via LRU (%s)", spec.ModelID, p)
			} else {
				cachedModelPath = localModel
			}
		}
	}

	// Decide staging location: shared storage if OutputSharePath is declared, otherwise coordinator small HTTP.
	stagingDir := ec.StagingDir
	kind := "small_http"
	stagingLogical := ""
	destDir := ""
	if spec.OutputSharePath != "" {
		var err error
		stagingDir, stagingLogical, destDir, err = resolveSharedMountStaging(ec.PathMapper, spec.OutputSharePath, ec.Job.ID, ec.Lease.ID)
		if err != nil {
			return nil, fmt.Errorf("resolve AI output share: %w", err)
		}
		kind = "shared_storage"
	} else {
		if err := ensureDir(stagingDir); err != nil {
			return nil, err
		}
	}

	// External command mode (runs under OS process group so GPU VRAM is freed on preemption).
	if len(spec.Command) > 0 {
		cmd := exec.Command(spec.Command[0], spec.Command[1:]...)
		cmd.Dir = ec.WorkDir
		cmd.Env = append(os.Environ(),
			"COLUMBINA_MODEL_PATH="+cachedModelPath,
			"COLUMBINA_STAGING_DIR="+stagingDir,
			"COLUMBINA_YIELD_FILE="+ec.YieldFile,
		)
		sw := appendLineWriter("stdout", ec.LogFunc)
		ew := appendLineWriter("stderr", ec.LogFunc)
		cmd.Stdout = sw
		cmd.Stderr = ew
		limits := ec.Limits
		limits.Label = fmt.Sprintf("ai_%s_%d", ec.Job.ID, ec.Lease.ID)
		limits.YieldFile = ec.YieldFile
		yielded, err := ec.ProcRunner.Run(ctx, cmd, limits, ec.YieldCh)
		sw.Flush()
		ew.Flush()
		if yielded {
			return &RunResult{Yielded: true, StagingDir: stagingDir, Checkpoint: ec.Job.Checkpoint}, ErrYielded
		}
		if err != nil {
			return nil, fmt.Errorf("AI command failed: %w", err)
		}
		manifest, err := storage.BuildManifest(ec.Job.ID, ec.Lease.ID, stagingDir, kind, stagingLogical, destDir)
		if err != nil {
			return nil, err
		}
		return &RunResult{Manifest: manifest, StagingDir: stagingDir}, nil
	}

	// Deterministic built-in chunked batch inference/embedding evaluation mode with full checkpoint resume.
	items := spec.BatchItems
	if len(items) == 0 {
		items = []string{"default-batch-item"}
	}
	var cp aiCheckpoint
	if len(ec.Job.Checkpoint) > 0 {
		if err := json.Unmarshal(ec.Job.Checkpoint, &cp); err == nil {
			ec.logf("stdout", "resuming AI batch from checkpoint index %d/%d", cp.LastIndex, len(items))
		}
	}
	cp.ModelID = spec.ModelID
	cp.TotalItems = len(items)

	var modelHash string
	if cachedModelPath != "" {
		modelHash, _, _ = storage.FileSHA256(cachedModelPath)
	}

	for i := cp.LastIndex; i < len(items); i++ {
		if ec.yielded() {
			cpBytes, _ := json.Marshal(cp)
			_ = ec.saveCheckpoint(cp)
			return &RunResult{Yielded: true, StagingDir: stagingDir, Checkpoint: json.RawMessage(cpBytes)}, ErrYielded
		}
		if spec.SimulateDelayMS > 0 {
			if sleepOrYield(ctx, ec.YieldCh, time.Duration(spec.SimulateDelayMS)*time.Millisecond) {
				cpBytes, _ := json.Marshal(cp)
				_ = ec.saveCheckpoint(cp)
				return &RunResult{Yielded: true, StagingDir: stagingDir, Checkpoint: json.RawMessage(cpBytes)}, ErrYielded
			}
		}
		h := sha256.Sum256([]byte(modelHash + ":" + spec.ModelID + ":" + items[i]))
		cp.PartialResults = append(cp.PartialResults, aiResultItem{
			Index:  i,
			Input:  items[i],
			Digest: hex.EncodeToString(h[:]),
		})
		cp.LastIndex = i + 1
		if (i+1)%spec.ChunkSize == 0 || i+1 == len(items) {
			_ = ec.saveCheckpoint(cp)
			if ec.ProgressFunc != nil {
				ec.ProgressFunc(((i + 1) * 100) / len(items))
			}
		}
	}

	outPath := filepath.Join(stagingDir, "ai-results.json")
	payload, err := json.MarshalIndent(map[string]any{
		"model_id":      spec.ModelID,
		"model_sha256":  modelHash,
		"total_items":   len(items),
		"results":       cp.PartialResults,
		"lease_id":      ec.Lease.ID,
		"completed_utc": time.Now().UTC().Format(time.RFC3339),
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(outPath, payload, 0o644); err != nil {
		return nil, err
	}
	manifest, err := storage.BuildManifest(ec.Job.ID, ec.Lease.ID, stagingDir, kind, stagingLogical, destDir)
	if err != nil {
		return nil, err
	}
	return &RunResult{Manifest: manifest, StagingDir: stagingDir}, nil
}
