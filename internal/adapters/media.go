package adapters

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"columbina/internal/storage"
	"columbina/internal/types"
)

// MediaSpec defines a shared-storage media transcode/render/verification job.
// Input and output MUST use logical share:// URIs so large media never proxies through the coordinator.
type MediaSpec struct {
	InputSharePath  string   `json:"input_share_path"`
	OutputSharePath string   `json:"output_share_path"`
	OutputName      string   `json:"output_name,omitempty"`
	Codec           string   `json:"codec,omitempty"`
	FFmpegArgs      []string `json:"ffmpeg_args,omitempty"`
	Mode            string   `json:"mode,omitempty"` // "ffmpeg" or "chunked_copy_verify"
	ChunkBytes      int      `json:"chunk_bytes,omitempty"`
}

type mediaCheckpoint struct {
	LeaseID         int64  `json:"lease_id,omitempty"`
	PartFile        string `json:"part_file,omitempty"`
	ChunksCompleted int    `json:"chunks_completed"`
	BytesWritten    int64  `json:"bytes_written"`
	PartialSHA256   string `json:"partial_sha256,omitempty"`
}

func cloneSHA256Hex(h hash.Hash) string {
	m, ok := h.(encoding.BinaryMarshaler)
	if !ok {
		return ""
	}
	state, err := m.MarshalBinary()
	if err != nil {
		return ""
	}
	cp := sha256.New()
	u, ok := cp.(encoding.BinaryUnmarshaler)
	if !ok {
		return ""
	}
	if err := u.UnmarshalBinary(state); err != nil {
		return ""
	}
	return hex.EncodeToString(cp.Sum(nil))
}

// MediaAdapter processes media jobs directly over mounted shared storage (SMB/NAS) with integrity checks.
type MediaAdapter struct{}

func (a *MediaAdapter) Name() string                 { return string(types.FamilyMedia) }
func (a *MediaAdapter) Family() types.WorkloadFamily { return types.FamilyMedia }
func (a *MediaAdapter) SandboxProfile() string       { return "standard" }
func (a *MediaAdapter) RetryPolicy() types.RetryPolicy {
	return types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 2, LeaseDurationSec: 300}
}

func (a *MediaAdapter) DefaultRequirements(spec json.RawMessage) (types.JobRequirements, error) {
	var s MediaSpec
	if len(spec) > 0 {
		if err := json.Unmarshal(spec, &s); err != nil {
			return types.JobRequirements{}, err
		}
	}
	req := types.JobRequirements{}
	mounts := map[string]struct{}{}
	for _, p := range []string{s.InputSharePath, s.OutputSharePath} {
		if p == "" {
			continue
		}
		m, _, err := storage.ParseLogicalURI(p)
		if err != nil {
			return types.JobRequirements{}, err
		}
		mounts[m] = struct{}{}
	}
	for m := range mounts {
		req.RequiredMounts = append(req.RequiredMounts, m)
	}
	if s.Codec != "" {
		req.RequiredCodecs = []string{s.Codec}
	}
	if s.Mode == "ffmpeg" || len(s.FFmpegArgs) > 0 {
		req.RequiredRuntimes = []string{"ffmpeg"}
	}
	return req, nil
}

func (a *MediaAdapter) Run(ctx context.Context, ec *ExecutionContext) (*RunResult, error) {
	var spec MediaSpec
	if err := json.Unmarshal(ec.Job.Spec, &spec); err != nil {
		return nil, fmt.Errorf("parse media spec: %w", err)
	}
	// Strictly require shared storage URIs — never proxy media through coordinator HTTP.
	_, inLocal, _, err := ec.PathMapper.Resolve(spec.InputSharePath)
	if err != nil {
		return nil, fmt.Errorf("media input must be on shared storage: %w", err)
	}
	stagingDir, stagingLogical, destDir, err := resolveSharedMountStaging(ec.PathMapper, spec.OutputSharePath, ec.Job.ID, ec.Lease.ID)
	if err != nil {
		return nil, fmt.Errorf("media output must be on shared storage: %w", err)
	}
	outName := spec.OutputName
	if outName == "" {
		outName = filepath.Base(inLocal)
	}
	outPath := filepath.Join(stagingDir, outName)

	mode := spec.Mode
	if mode == "" {
		if len(spec.FFmpegArgs) > 0 {
			mode = "ffmpeg"
		} else {
			mode = "chunked_copy_verify"
		}
	}

	if mode == "ffmpeg" {
		args := []string{"-y", "-i", inLocal}
		args = append(args, spec.FFmpegArgs...)
		args = append(args, outPath)
		cmd := exec.Command("ffmpeg", args...)
		sw := appendLineWriter("stdout", ec.LogFunc)
		ew := appendLineWriter("stderr", ec.LogFunc)
		cmd.Stdout = sw
		cmd.Stderr = ew
		limits := ec.Limits
		limits.Label = fmt.Sprintf("media_%s_%d", ec.Job.ID, ec.Lease.ID)
		yielded, err := ec.ProcRunner.Run(ctx, cmd, limits, ec.YieldCh)
		sw.Flush()
		ew.Flush()
		if yielded {
			return &RunResult{Yielded: true, StagingDir: stagingDir}, ErrYielded
		}
		if err != nil {
			return nil, fmt.Errorf("ffmpeg failed: %w", err)
		}
	} else {
		// Chunked shared-storage processing with integrity verification and real checkpoint resume.
		mountName, _, _, err := ec.PathMapper.Resolve(spec.OutputSharePath)
		if err != nil {
			return nil, fmt.Errorf("media output mount resolution failed: %w", err)
		}
		mountRoot, _ := ec.PathMapper.MountRoot(mountName)
		ckptDir := filepath.Join(mountRoot, ".checkpoints", ec.Job.ID)
		if err := os.MkdirAll(ckptDir, 0o755); err != nil {
			return nil, err
		}
		// Strictly fence each attempt's partial file per lease so overlapping attempts never collide.
		partName := fmt.Sprintf("lease_%d_%s.part", ec.Lease.ID, outName)
		partPath := filepath.Join(ckptDir, partName)

		inF, err := os.Open(inLocal)
		if err != nil {
			return nil, err
		}
		defer inF.Close()
		inInfo, err := inF.Stat()
		if err != nil {
			return nil, err
		}

		outF, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return nil, err
		}
		runningHash := sha256.New()
		cp := mediaCheckpoint{LeaseID: ec.Lease.ID, PartFile: partName}

		if len(ec.Job.Checkpoint) > 0 {
			var prev mediaCheckpoint
			if err := json.Unmarshal(ec.Job.Checkpoint, &prev); err == nil &&
				prev.PartFile != "" &&
				filepath.Base(prev.PartFile) == prev.PartFile &&
				prev.BytesWritten > 0 &&
				prev.BytesWritten <= inInfo.Size() &&
				prev.PartialSHA256 != "" {
				prevPath := filepath.Join(ckptDir, prev.PartFile)
				if prevF, oErr := os.Open(prevPath); oErr == nil {
					copied, cErr := io.Copy(io.MultiWriter(outF, runningHash), io.LimitReader(prevF, prev.BytesWritten))
					prevF.Close()
					if cErr == nil && copied == prev.BytesWritten && cloneSHA256Hex(runningHash) == prev.PartialSHA256 {
						if sErr := outF.Sync(); sErr == nil {
							if _, skErr := inF.Seek(prev.BytesWritten, io.SeekStart); skErr == nil {
								cp.ChunksCompleted = prev.ChunksCompleted
								cp.BytesWritten = prev.BytesWritten
								cp.PartialSHA256 = prev.PartialSHA256
								ec.logf("stdout", "resuming media copy at %d/%d bytes (chunk %d)", cp.BytesWritten, inInfo.Size(), cp.ChunksCompleted)
							} else {
								_ = outF.Truncate(0)
								_, _ = outF.Seek(0, io.SeekStart)
								runningHash = sha256.New()
							}
						} else {
							_ = outF.Truncate(0)
							_, _ = outF.Seek(0, io.SeekStart)
							runningHash = sha256.New()
						}
					} else {
						_ = outF.Truncate(0)
						_, _ = outF.Seek(0, io.SeekStart)
						runningHash = sha256.New()
					}
				}
			}
		}

		chunkSize := spec.ChunkBytes
		if chunkSize <= 0 {
			chunkSize = 64 * 1024
		}
		buf := make([]byte, chunkSize)
		for {
			if ec.yielded() {
				_ = outF.Sync()
				_ = outF.Close()
				cpBytes, _ := json.Marshal(cp)
				_ = ec.saveCheckpoint(cp)
				return &RunResult{Yielded: true, StagingDir: stagingDir, Checkpoint: json.RawMessage(cpBytes)}, ErrYielded
			}
			n, rErr := inF.Read(buf)
			if n > 0 {
				if _, wErr := outF.Write(buf[:n]); wErr != nil {
					outF.Close()
					return nil, wErr
				}
				_, _ = runningHash.Write(buf[:n])
				if sErr := outF.Sync(); sErr != nil {
					outF.Close()
					return nil, sErr
				}
				cp.ChunksCompleted++
				cp.BytesWritten += int64(n)
				cp.PartialSHA256 = cloneSHA256Hex(runningHash)
				_ = ec.saveCheckpoint(cp)
				if inInfo.Size() > 0 && ec.ProgressFunc != nil {
					ec.ProgressFunc(int((cp.BytesWritten * 100) / inInfo.Size()))
				}
			}
			if rErr == io.EOF {
				break
			}
			if rErr != nil {
				outF.Close()
				return nil, rErr
			}
		}
		if err := outF.Sync(); err != nil {
			outF.Close()
			return nil, err
		}
		if err := outF.Close(); err != nil {
			return nil, err
		}
		// Integrity check comparing source and staged output SHA-256.
		srcHash, _, err := storage.FileSHA256(inLocal)
		if err != nil {
			return nil, err
		}
		dstHash, dstSize, err := storage.FileSHA256(partPath)
		if err != nil {
			return nil, err
		}
		if srcHash != dstHash {
			return nil, fmt.Errorf("media output integrity check failed: src=%s dst=%s", srcHash, dstHash)
		}
		if err := os.Rename(partPath, outPath); err != nil {
			return nil, fmt.Errorf("move completed media output into staging: %w", err)
		}
		_ = os.RemoveAll(ckptDir)
		meta, _ := json.MarshalIndent(map[string]any{
			"source":        spec.InputSharePath,
			"output_name":   outName,
			"codec":         spec.Codec,
			"sha256":        dstHash,
			"size_bytes":    dstSize,
			"verified_utc":  time.Now().UTC().Format(time.RFC3339),
			"integrity_ok":  true,
		}, "", "  ")
		_ = os.WriteFile(filepath.Join(stagingDir, "integrity.json"), meta, 0o644)
	}

	manifest, err := storage.BuildManifest(ec.Job.ID, ec.Lease.ID, stagingDir, "shared_storage", stagingLogical, destDir)
	if err != nil {
		return nil, err
	}
	return &RunResult{Manifest: manifest, StagingDir: stagingDir}, nil
}
