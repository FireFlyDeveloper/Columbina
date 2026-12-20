package adapters

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"

	"columbina/internal/storage"
	"columbina/internal/types"
)

// LargeFilesSpec defines locality-strict shared-storage archival, compression, or checksumming.
type LargeFilesSpec struct {
	SourceSharePath    string  `json:"source_share_path"`
	OutputSharePath    string  `json:"output_share_path"`
	Operation          string  `json:"operation"` // "checksum_tree", "archive_tar_gz", "compress_gzip"
	BandwidthLimitMBps float64 `json:"bandwidth_limit_mbps,omitempty"`
}

// LargeFilesAdapter operates strictly on mounted shared paths rather than copying over HTTP.
type LargeFilesAdapter struct{}

func (a *LargeFilesAdapter) Name() string                 { return string(types.FamilyLargeFiles) }
func (a *LargeFilesAdapter) Family() types.WorkloadFamily { return types.FamilyLargeFiles }
func (a *LargeFilesAdapter) SandboxProfile() string       { return "standard" }
func (a *LargeFilesAdapter) RetryPolicy() types.RetryPolicy {
	return types.RetryPolicy{RetrySafe: true, SupportsCheckpoints: false, MaxRetries: 2, LeaseDurationSec: 300}
}

func (a *LargeFilesAdapter) DefaultRequirements(spec json.RawMessage) (types.JobRequirements, error) {
	var s LargeFilesSpec
	if len(spec) > 0 {
		if err := json.Unmarshal(spec, &s); err != nil {
			return types.JobRequirements{}, err
		}
	}
	mounts := map[string]struct{}{}
	for _, p := range []string{s.SourceSharePath, s.OutputSharePath} {
		// Fail closed: large_files rejects any non-share:// path immediately!
		m, _, err := storage.ParseLogicalURI(p)
		if err != nil {
			return types.JobRequirements{}, fmt.Errorf("large_files requires strict shared storage URI: %w", err)
		}
		mounts[m] = struct{}{}
	}
	req := types.JobRequirements{}
	for m := range mounts {
		req.RequiredMounts = append(req.RequiredMounts, m)
	}
	sort.Strings(req.RequiredMounts)
	return req, nil
}

func (a *LargeFilesAdapter) Run(ctx context.Context, ec *ExecutionContext) (*RunResult, error) {
	var spec LargeFilesSpec
	if err := json.Unmarshal(ec.Job.Spec, &spec); err != nil {
		return nil, fmt.Errorf("parse large_files spec: %w", err)
	}
	// Strict data locality check: reject non-share:// paths.
	_, srcLocal, _, err := ec.PathMapper.Resolve(spec.SourceSharePath)
	if err != nil {
		return nil, fmt.Errorf("large_files source must be share:// path: %w", err)
	}
	stagingDir, stagingLogical, destDir, err := resolveSharedMountStaging(ec.PathMapper, spec.OutputSharePath, ec.Job.ID, ec.Lease.ID)
	if err != nil {
		return nil, fmt.Errorf("large_files output must be share:// path: %w", err)
	}

	bytesPerSec := spec.BandwidthLimitMBps * 1024 * 1024

	switch spec.Operation {
	case "", "checksum_tree":
		type fileDigest struct {
			RelPath   string `json:"rel_path"`
			SizeBytes int64  `json:"size_bytes"`
			SHA256    string `json:"sha256"`
		}
		var digests []fileDigest
		err := filepath.WalkDir(srcLocal, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil {
				return wErr
			}
			if d.IsDir() {
				return nil
			}
			if ec.yielded() || ctx.Err() != nil {
				return ErrYielded
			}
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			h := sha256.New()
			n, err := copyWithRateLimit(h, f, bytesPerSec)
			f.Close()
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(srcLocal, p)
			if rel == "." {
				rel = filepath.Base(p)
			}
			digests = append(digests, fileDigest{
				RelPath:   filepath.ToSlash(rel),
				SizeBytes: n,
				SHA256:    hex.EncodeToString(h.Sum(nil)),
			})
			return nil
		})
		if err == ErrYielded {
			return &RunResult{Yielded: true, StagingDir: stagingDir}, ErrYielded
		}
		if err != nil {
			return nil, err
		}
		out, _ := json.MarshalIndent(map[string]any{
			"source":  spec.SourceSharePath,
			"files":   digests,
			"count":   len(digests),
		}, "", "  ")
		if err := os.WriteFile(filepath.Join(stagingDir, "checksums.json"), out, 0o644); err != nil {
			return nil, err
		}
	case "archive_tar_gz":
		archivePath := filepath.Join(stagingDir, "archive.tar.gz")
		outF, err := os.OpenFile(archivePath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return nil, err
		}
		gw := gzip.NewWriter(outF)
		tw := tar.NewWriter(gw)
		err = filepath.WalkDir(srcLocal, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil || d.IsDir() {
				return wErr
			}
			if ec.yielded() || ctx.Err() != nil {
				return ErrYielded
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(srcLocal, p)
			if rel == "." {
				rel = filepath.Base(p)
			}
			hdr, err := tar.FileInfoHeader(info, "")
			if err != nil {
				return err
			}
			hdr.Name = filepath.ToSlash(rel)
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			inF, err := os.Open(p)
			if err != nil {
				return err
			}
			_, copyErr := copyWithRateLimit(tw, inF, bytesPerSec)
			inF.Close()
			return copyErr
		})
		_ = tw.Close()
		_ = gw.Close()
		_ = outF.Close()
		if err == ErrYielded {
			return &RunResult{Yielded: true, StagingDir: stagingDir}, ErrYielded
		}
		if err != nil {
			return nil, err
		}
	case "compress_gzip":
		inF, err := os.Open(srcLocal)
		if err != nil {
			return nil, err
		}
		defer inF.Close()
		outPath := filepath.Join(stagingDir, filepath.Base(srcLocal)+".gz")
		outF, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return nil, err
		}
		gw := gzip.NewWriter(outF)
		_, copyErr := copyWithRateLimit(gw, inF, bytesPerSec)
		_ = gw.Close()
		_ = outF.Close()
		if copyErr != nil {
			return nil, copyErr
		}
	default:
		return nil, fmt.Errorf("unsupported large_files operation: %q", spec.Operation)
	}

	manifest, err := storage.BuildManifest(ec.Job.ID, ec.Lease.ID, stagingDir, "shared_storage", stagingLogical, destDir)
	if err != nil {
		return nil, err
	}
	return &RunResult{Manifest: manifest, StagingDir: stagingDir}, nil
}

func copyWithRateLimit(dst io.Writer, src io.Reader, bytesPerSec float64) (int64, error) {
	if bytesPerSec <= 0 {
		return io.Copy(dst, src)
	}
	buf := make([]byte, 32*1024)
	var total int64
	start := time.Now()
	for {
		n, rErr := src.Read(buf)
		if n > 0 {
			if _, wErr := dst.Write(buf[:n]); wErr != nil {
				return total, wErr
			}
			total += int64(n)
			expectedElapsed := time.Duration(float64(total) / bytesPerSec * float64(time.Second))
			if wait := expectedElapsed - time.Since(start); wait > 0 {
				time.Sleep(wait)
			}
		}
		if rErr == io.EOF {
			return total, nil
		}
		if rErr != nil {
			return total, rErr
		}
	}
}
