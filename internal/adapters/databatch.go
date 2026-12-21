package adapters

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"columbina/internal/storage"
	"columbina/internal/types"
)

// DataBatchSpec defines explicit-input deterministic batch jobs (reports, indexing, simulations).
type DataBatchSpec struct {
	InputSharePath  string   `json:"input_share_path"`
	OutputSharePath string   `json:"output_share_path"`
	Operation       string   `json:"operation"` // "word_index", "csv_summary", "command"
	Command         []string `json:"command,omitempty"`
}

type dataBatchCheckpoint struct {
	LastFileIndex    int            `json:"last_file_index"`
	InputFingerprint string         `json:"input_fingerprint,omitempty"`
	Counts           map[string]int `json:"counts,omitempty"`
}

func fingerprintInputFiles(baseDir string, files []string) (string, map[string]string, error) {
	h := sha256.New()
	perFile := make(map[string]string, len(files))
	for _, f := range files {
		digest, size, err := storage.FileSHA256(f)
		if err != nil {
			return "", nil, err
		}
		rel, _ := filepath.Rel(baseDir, f)
		_, _ = fmt.Fprintf(h, "%s|%d|%s\n", filepath.ToSlash(rel), size, digest)
		perFile[f] = digest
	}
	return hex.EncodeToString(h.Sum(nil)), perFile, nil
}

// DataBatchAdapter executes deterministic repeat-safe batch jobs with lease-fenced output promotion.
type DataBatchAdapter struct{}

func (a *DataBatchAdapter) Name() string                 { return string(types.FamilyDataBatch) }
func (a *DataBatchAdapter) Family() types.WorkloadFamily { return types.FamilyDataBatch }
func (a *DataBatchAdapter) SandboxProfile() string       { return "standard" }
func (a *DataBatchAdapter) RetryPolicy() types.RetryPolicy {
	return types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: true, MaxRetries: 2, LeaseDurationSec: 300}
}

func (a *DataBatchAdapter) DefaultRequirements(spec json.RawMessage) (types.JobRequirements, error) {
	var s DataBatchSpec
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
	return req, nil
}

func (a *DataBatchAdapter) Run(ctx context.Context, ec *ExecutionContext) (*RunResult, error) {
	var spec DataBatchSpec
	if err := json.Unmarshal(ec.Job.Spec, &spec); err != nil {
		return nil, fmt.Errorf("parse data_batch spec: %w", err)
	}
	_, inLocal, _, err := ec.PathMapper.Resolve(spec.InputSharePath)
	if err != nil {
		return nil, fmt.Errorf("resolve data_batch input: %w", err)
	}
	stagingDir, stagingLogical, destDir, err := resolveSharedMountStaging(ec.PathMapper, spec.OutputSharePath, ec.Job.ID, ec.Lease.ID)
	if err != nil {
		return nil, fmt.Errorf("resolve data_batch output: %w", err)
	}

	switch spec.Operation {
	case "", "word_index":
		files, err := collectInputFiles(inLocal)
		if err != nil {
			return nil, err
		}
		inputFP, fileHashes, err := fingerprintInputFiles(inLocal, files)
		if err != nil {
			return nil, err
		}
		counts := make(map[string]int)
		var cp dataBatchCheckpoint
		startIdx := 0
		if len(ec.Job.Checkpoint) > 0 {
			if err := json.Unmarshal(ec.Job.Checkpoint, &cp); err == nil &&
				cp.InputFingerprint == inputFP &&
				cp.LastFileIndex > 0 &&
				cp.LastFileIndex <= len(files) &&
				cp.Counts != nil {
				counts = cp.Counts
				startIdx = cp.LastFileIndex
				ec.logf("stdout", "resuming data_batch word_index from file %d/%d", startIdx, len(files))
			} else {
				if cp.InputFingerprint != "" && cp.InputFingerprint != inputFP {
					ec.logf("stdout", "data_batch inputs changed since checkpoint; restarting from file 0")
				}
				cp = dataBatchCheckpoint{}
			}
		}
		cp.InputFingerprint = inputFP
		for i := startIdx; i < len(files); i++ {
			f := files[i]
			if ec.yielded() {
				cp.InputFingerprint = inputFP
				cp.Counts = counts
				cpBytes, _ := json.Marshal(cp)
				_ = ec.saveCheckpoint(cp)
				return &RunResult{Yielded: true, StagingDir: stagingDir, Checkpoint: json.RawMessage(cpBytes)}, ErrYielded
			}
			data, err := os.ReadFile(f)
			if err != nil {
				return nil, err
			}
			sum := sha256.Sum256(data)
			if !strings.EqualFold(hex.EncodeToString(sum[:]), fileHashes[f]) {
				return nil, fmt.Errorf("data_batch input %q changed during execution", filepath.Base(f))
			}
			for _, w := range strings.Fields(strings.ToLower(string(data))) {
				counts[w]++
			}
			cp.LastFileIndex = i + 1
			cp.InputFingerprint = inputFP
			cp.Counts = counts
			_ = ec.saveCheckpoint(cp)
			if ec.ProgressFunc != nil && len(files) > 0 {
				ec.ProgressFunc(((i + 1) * 100) / len(files))
			}
		}
		filesAfter, err := collectInputFiles(inLocal)
		if err != nil {
			return nil, err
		}
		endFP, _, err := fingerprintInputFiles(inLocal, filesAfter)
		if err != nil {
			return nil, err
		}
		if endFP != inputFP {
			return nil, errors.New("data_batch inputs changed during execution")
		}
		out, err := json.MarshalIndent(map[string]any{
			"operation":   "word_index",
			"files_count": len(files),
			"unique_words": len(counts),
			"counts":      counts,
		}, "", "  ")
		if err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(stagingDir, "index.json"), out, 0o644); err != nil {
			return nil, err
		}
	case "csv_summary":
		f, err := os.Open(inLocal)
		if err != nil {
			return nil, err
		}
		rows, err := csv.NewReader(f).ReadAll()
		f.Close()
		if err != nil {
			return nil, err
		}
		numericCols := map[int]float64{}
		numericCounts := map[int]int{}
		for rIdx, row := range rows {
			if rIdx == 0 {
				continue
			}
			for cIdx, val := range row {
				if num, pErr := strconv.ParseFloat(strings.TrimSpace(val), 64); pErr == nil {
					numericCols[cIdx] += num
					numericCounts[cIdx]++
				}
			}
		}
		summary := map[string]any{
			"operation": "csv_summary",
			"rows":      len(rows),
			"sums":      numericCols,
			"counts":    numericCounts,
		}
		out, _ := json.MarshalIndent(summary, "", "  ")
		if err := os.WriteFile(filepath.Join(stagingDir, "summary.json"), out, 0o644); err != nil {
			return nil, err
		}
	case "command":
		if len(spec.Command) == 0 {
			return nil, fmt.Errorf("data_batch operation=command requires command")
		}
		cmd := exec.Command(spec.Command[0], spec.Command[1:]...)
		cmd.Env = append(os.Environ(),
			"COLUMBINA_INPUT_PATH="+inLocal,
			"COLUMBINA_STAGING_DIR="+stagingDir,
		)
		sw := appendLineWriter("stdout", ec.LogFunc)
		ew := appendLineWriter("stderr", ec.LogFunc)
		cmd.Stdout = sw
		cmd.Stderr = ew
		limits := ec.Limits
		limits.Label = fmt.Sprintf("batch_%s_%d", ec.Job.ID, ec.Lease.ID)
		yielded, err := ec.ProcRunner.Run(ctx, cmd, limits, ec.YieldCh)
		sw.Flush()
		ew.Flush()
		if yielded {
			return &RunResult{Yielded: true, StagingDir: stagingDir}, ErrYielded
		}
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported data_batch operation: %q", spec.Operation)
	}

	manifest, err := storage.BuildManifest(ec.Job.ID, ec.Lease.ID, stagingDir, "shared_storage", stagingLogical, destDir)
	if err != nil {
		return nil, err
	}
	return &RunResult{Manifest: manifest, StagingDir: stagingDir}, nil
}

func collectInputFiles(path string) ([]string, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return []string{path}, nil
	}
	var out []string
	err = filepath.WalkDir(path, func(p string, d os.DirEntry, wErr error) error {
		if wErr != nil {
			return wErr
		}
		if !d.IsDir() {
			out = append(out, p)
		}
		return nil
	})
	sort.Strings(out)
	return out, err
}
