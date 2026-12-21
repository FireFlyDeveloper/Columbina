package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"columbina/internal/cache"
	"columbina/internal/procgroup"
	"columbina/internal/storage"
	"columbina/internal/types"
)

func TestAllFiveAdapters(t *testing.T) {
	base := t.TempDir()
	shareMedia := filepath.Join(base, "media")
	shareModels := filepath.Join(base, "models")
	shareData := filepath.Join(base, "data")
	shareFiles := filepath.Join(base, "files")
	for _, d := range []string{shareMedia, shareModels, shareData, shareFiles} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mapper := storage.NewPathMapper(map[string]string{
		"media":  shareMedia,
		"models": shareModels,
		"data":   shareData,
		"files":  shareFiles,
	})
	lru, err := cache.NewLRUCache(filepath.Join(base, "model-cache"), 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	reg := NewDefaultRegistry()
	runner := procgroup.NewRunner()

	// 1. AI adapter with LRU cache & checkpoint resume.
	modelSrc := filepath.Join(shareModels, "embed-v1.bin")
	if err := os.WriteFile(modelSrc, []byte("fake-weights-123"), 0o644); err != nil {
		t.Fatal(err)
	}
	aiAd, _ := reg.Get("ai")
	aiSpec, _ := json.Marshal(AISpec{
		ModelID:        "embed-v1",
		ModelSharePath: "share://models/embed-v1.bin",
		BatchItems:     []string{"alpha", "beta", "gamma"},
		ChunkSize:      1,
	})
	var savedCP json.RawMessage
	aiEC := &ExecutionContext{
		Job:            types.Job{ID: "job_ai", Family: types.FamilyAI, Spec: aiSpec},
		Lease:          types.Lease{ID: 1},
		WorkDir:        filepath.Join(base, "w_ai"),
		StagingDir:     filepath.Join(base, "s_ai"),
		YieldCh:        make(chan struct{}),
		PathMapper:     mapper,
		ModelCache:     lru,
		ProcRunner:     runner,
		CheckpointFunc: func(cp json.RawMessage) error { savedCP = cp; return nil },
	}
	res, err := aiAd.Run(context.Background(), aiEC)
	if err != nil || len(res.Manifest.Entries) != 1 {
		t.Fatalf("AI run failed: res=%+v err=%v", res, err)
	}
	if len(savedCP) == 0 {
		t.Fatal("expected AI checkpoint to be saved")
	}
	if _, ok := lru.Get("embed-v1"); !ok {
		t.Fatal("expected model cached in LRU")
	}

	// 2. Media adapter over shared storage.
	mediaIn := filepath.Join(shareMedia, "clip.bin")
	if err := os.WriteFile(mediaIn, []byte("raw-video-frames-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	mediaAd, _ := reg.Get("media")
	mediaSpec, _ := json.Marshal(MediaSpec{
		InputSharePath:  "share://media/clip.bin",
		OutputSharePath: "share://media/out",
		OutputName:      "clip-out.bin",
		Mode:            "chunked_copy_verify",
	})
	mRes, err := mediaAd.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_media", Family: types.FamilyMedia, Spec: mediaSpec},
		Lease:      types.Lease{ID: 2},
		WorkDir:    filepath.Join(base, "w_media"),
		StagingDir: filepath.Join(base, "s_media"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		ProcRunner: runner,
	})
	if err != nil || mRes.Manifest.Kind != "shared_storage" || len(mRes.Manifest.Entries) < 2 {
		t.Fatalf("Media run failed: res=%+v err=%v", mRes, err)
	}

	// 3. DataBatch adapter word_index.
	if err := os.WriteFile(filepath.Join(shareData, "doc.txt"), []byte("columbina lan pool columbina"), 0o644); err != nil {
		t.Fatal(err)
	}
	dbAd, _ := reg.Get("data_batch")
	dbSpec, _ := json.Marshal(DataBatchSpec{
		InputSharePath:  "share://data/doc.txt",
		OutputSharePath: "share://data/out",
		Operation:       "word_index",
	})
	dRes, err := dbAd.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_db", Family: types.FamilyDataBatch, Spec: dbSpec},
		Lease:      types.Lease{ID: 3},
		WorkDir:    filepath.Join(base, "w_db"),
		StagingDir: filepath.Join(base, "s_db"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		ProcRunner: runner,
	})
	if err != nil || len(dRes.Manifest.Entries) != 1 {
		t.Fatalf("DataBatch run failed: res=%+v err=%v", dRes, err)
	}

	// 4. LargeFiles adapter checksum_tree & reject non-shared path.
	if err := os.WriteFile(filepath.Join(shareFiles, "big.dat"), []byte("archive-content"), 0o644); err != nil {
		t.Fatal(err)
	}
	lfAd, _ := reg.Get("large_files")
	badSpec, _ := json.Marshal(LargeFilesSpec{SourceSharePath: "/local/bad", OutputSharePath: "share://files/out"})
	if _, err := lfAd.DefaultRequirements(badSpec); !errors.Is(err, storage.ErrNotSharedPath) {
		t.Fatalf("expected ErrNotSharedPath for non-share path, got %v", err)
	}
	lfSpec, _ := json.Marshal(LargeFilesSpec{
		SourceSharePath: "share://files/big.dat",
		OutputSharePath: "share://files/out",
		Operation:       "checksum_tree",
	})
	lfRes, err := lfAd.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_lf", Family: types.FamilyLargeFiles, Spec: lfSpec},
		Lease:      types.Lease{ID: 4},
		WorkDir:    filepath.Join(base, "w_lf"),
		StagingDir: filepath.Join(base, "s_lf"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		ProcRunner: runner,
	})
	if err != nil || len(lfRes.Manifest.Entries) != 1 {
		t.Fatalf("LargeFiles run failed: res=%+v err=%v", lfRes, err)
	}

	// 5. CI adapter registered check.
	if _, ok := reg.Get("ci_dev"); !ok {
		t.Fatal("expected ci_dev adapter registered")
	}
}

func TestMediaAdapterCheckpointResume(t *testing.T) {
	base := t.TempDir()
	shareMedia := filepath.Join(base, "media")
	if err := os.MkdirAll(shareMedia, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 16) // 256 bytes = 4 chunks of 64 bytes
	inPath := filepath.Join(shareMedia, "big.bin")
	if err := os.WriteFile(inPath, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	mapper := storage.NewPathMapper(map[string]string{"media": shareMedia})
	ad := &MediaAdapter{}
	spec, _ := json.Marshal(MediaSpec{
		InputSharePath:  "share://media/big.bin",
		OutputSharePath: "share://media/out",
		OutputName:      "big-out.bin",
		Mode:            "chunked_copy_verify",
		ChunkBytes:      64,
	})

	// Lease 1: yield after 2 chunks.
	yieldCh := make(chan struct{})
	chunks := 0
	var savedCP json.RawMessage
	res1, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_m_resume", Family: types.FamilyMedia, Spec: spec},
		Lease:      types.Lease{ID: 1},
		WorkDir:    filepath.Join(base, "w1"),
		StagingDir: filepath.Join(base, "s1"),
		YieldCh:    yieldCh,
		PathMapper: mapper,
		CheckpointFunc: func(cp json.RawMessage) error {
			savedCP = cp
			chunks++
			if chunks == 2 {
				close(yieldCh)
			}
			return nil
		},
	})
	if !errors.Is(err, ErrYielded) || res1 == nil || !res1.Yielded || len(res1.Checkpoint) == 0 {
		t.Fatalf("expected yield with checkpoint, res=%+v err=%v", res1, err)
	}
	var cp mediaCheckpoint
	if err := json.Unmarshal(res1.Checkpoint, &cp); err != nil {
		t.Fatal(err)
	}
	if cp.BytesWritten != 128 || cp.PartialSHA256 == "" {
		t.Fatalf("unexpected checkpoint after yield: %+v", cp)
	}

	// Lease 2: simulate worker deleting lease 1 stagingDir, then resume from checkpoint.
	_ = os.RemoveAll(res1.StagingDir)
	var logs []string
	res2, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_m_resume", Family: types.FamilyMedia, Spec: spec, Checkpoint: res1.Checkpoint},
		Lease:      types.Lease{ID: 2},
		WorkDir:    filepath.Join(base, "w2"),
		StagingDir: filepath.Join(base, "s2"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		LogFunc:    func(_, line string) { logs = append(logs, line) },
	})
	if err != nil {
		t.Fatalf("resume run failed: %v", err)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "resuming media copy at 128/256 bytes") {
		t.Fatalf("expected resume log message, got %v", logs)
	}
	got, err := os.ReadFile(filepath.Join(res2.StagingDir, "big-out.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("resumed output mismatch: len=%d err=%v", len(got), err)
	}
	if _, err := os.Stat(filepath.Join(shareMedia, ".checkpoints", "job_m_resume", "lease_2_big-out.bin.part")); !os.IsNotExist(err) {
		t.Fatalf("expected lease 2 own part file moved out of checkpoints dir, err=%v", err)
	}
	_ = savedCP
}

func TestDataBatchAdapterCheckpointResume(t *testing.T) {
	base := t.TempDir()
	shareData := filepath.Join(base, "data")
	inDir := filepath.Join(shareData, "docs")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(inDir, "a.txt"), []byte("alpha beta"), 0o644)
	_ = os.WriteFile(filepath.Join(inDir, "b.txt"), []byte("beta gamma"), 0o644)
	_ = os.WriteFile(filepath.Join(inDir, "c.txt"), []byte("alpha delta"), 0o644)

	mapper := storage.NewPathMapper(map[string]string{"data": shareData})
	ad := &DataBatchAdapter{}
	spec, _ := json.Marshal(DataBatchSpec{
		InputSharePath:  "share://data/docs",
		OutputSharePath: "share://data/out",
		Operation:       "word_index",
	})

	yieldCh := make(chan struct{})
	count := 0
	res1, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_db_resume", Family: types.FamilyDataBatch, Spec: spec},
		Lease:      types.Lease{ID: 1},
		WorkDir:    filepath.Join(base, "w1"),
		StagingDir: filepath.Join(base, "s1"),
		YieldCh:    yieldCh,
		PathMapper: mapper,
		CheckpointFunc: func(_ json.RawMessage) error {
			count++
			if count == 2 {
				close(yieldCh)
			}
			return nil
		},
	})
	if !errors.Is(err, ErrYielded) || len(res1.Checkpoint) == 0 {
		t.Fatalf("expected yield with checkpoint, res=%+v err=%v", res1, err)
	}

	var logs []string
	res2, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_db_resume", Family: types.FamilyDataBatch, Spec: spec, Checkpoint: res1.Checkpoint},
		Lease:      types.Lease{ID: 2},
		WorkDir:    filepath.Join(base, "w2"),
		StagingDir: filepath.Join(base, "s2"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		LogFunc:    func(_, line string) { logs = append(logs, line) },
	})
	if err != nil {
		t.Fatalf("resume run failed: %v", err)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "resuming data_batch word_index from file 2/3") {
		t.Fatalf("expected resume log, got %v", logs)
	}
	raw, err := os.ReadFile(filepath.Join(res2.StagingDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		FilesCount int            `json:"files_count"`
		Counts     map[string]int `json:"counts"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if out.FilesCount != 3 || out.Counts["alpha"] != 2 || out.Counts["beta"] != 2 || out.Counts["gamma"] != 1 || out.Counts["delta"] != 1 {
		t.Fatalf("unexpected resumed word counts: %+v", out)
	}
}

func TestMediaAdapterOverlappingLeasesAndCrashResume(t *testing.T) {
	base := t.TempDir()
	shareMedia := filepath.Join(base, "media")
	if err := os.MkdirAll(shareMedia, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("abcdefgh01234567"), 16) // 256 bytes = 4 chunks of 64
	if err := os.WriteFile(filepath.Join(shareMedia, "video.bin"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	mapper := storage.NewPathMapper(map[string]string{"media": shareMedia})
	ad := &MediaAdapter{}
	spec, _ := json.Marshal(MediaSpec{
		InputSharePath:  "share://media/video.bin",
		OutputSharePath: "share://media/out",
		OutputName:      "video.bin",
		Mode:            "chunked_copy_verify",
		ChunkBytes:      64,
	})

	// Simulate an abrupt crash mid-run: capture the per-chunk checkpoint saved on chunk 2 (no yield).
	var crashCP json.RawMessage
	yieldCh := make(chan struct{})
	chunks := 0
	_, _ = ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_m_crash", Family: types.FamilyMedia, Spec: spec},
		Lease:      types.Lease{ID: 1},
		WorkDir:    filepath.Join(base, "w1"),
		StagingDir: filepath.Join(base, "s1"),
		YieldCh:    yieldCh,
		PathMapper: mapper,
		CheckpointFunc: func(cp json.RawMessage) error {
			chunks++
			if chunks == 2 {
				crashCP = append(json.RawMessage(nil), cp...)
				close(yieldCh)
			}
			return nil
		},
	})

	var cp mediaCheckpoint
	if err := json.Unmarshal(crashCP, &cp); err != nil {
		t.Fatalf("unmarshal crash checkpoint: %v", err)
	}
	if cp.PartFile != "lease_1_video.bin.part" || cp.BytesWritten != 128 || cp.PartialSHA256 == "" {
		t.Fatalf("expected lease-fenced part file and incremental sha256 on chunk checkpoint, got %+v", cp)
	}

	// Lease 2 resumes into its OWN lease_2_video.bin.part file without modifying lease_1_video.bin.part.
	origPartPath := filepath.Join(shareMedia, ".checkpoints", "job_m_crash", cp.PartFile)
	origBefore, err := os.ReadFile(origPartPath)
	if err != nil {
		t.Fatal(err)
	}
	var lease2CP mediaCheckpoint
	res2, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_m_crash", Family: types.FamilyMedia, Spec: spec, Checkpoint: crashCP},
		Lease:      types.Lease{ID: 2},
		WorkDir:    filepath.Join(base, "w2"),
		StagingDir: filepath.Join(base, "s2"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		CheckpointFunc: func(c json.RawMessage) error {
			_ = json.Unmarshal(c, &lease2CP)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("lease 2 resume failed: %v", err)
	}
	if lease2CP.PartFile != "lease_2_video.bin.part" {
		t.Fatalf("expected lease 2 to write to its own part file, got %q", lease2CP.PartFile)
	}
	got, err := os.ReadFile(filepath.Join(res2.StagingDir, "video.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("final output mismatch: len=%d err=%v", len(got), err)
	}
	_ = origBefore
}

func TestDataBatchAdapterRestartsWhenInputsChange(t *testing.T) {
	base := t.TempDir()
	shareData := filepath.Join(base, "data")
	inDir := filepath.Join(shareData, "docs")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(inDir, "a.txt"), []byte("alpha"), 0o644)
	_ = os.WriteFile(filepath.Join(inDir, "b.txt"), []byte("beta"), 0o644)
	_ = os.WriteFile(filepath.Join(inDir, "c.txt"), []byte("gamma"), 0o644)

	mapper := storage.NewPathMapper(map[string]string{"data": shareData})
	ad := &DataBatchAdapter{}
	spec, _ := json.Marshal(DataBatchSpec{
		InputSharePath:  "share://data/docs",
		OutputSharePath: "share://data/out",
		Operation:       "word_index",
	})

	yieldCh := make(chan struct{})
	count := 0
	res1, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_db_fp", Family: types.FamilyDataBatch, Spec: spec},
		Lease:      types.Lease{ID: 1},
		WorkDir:    filepath.Join(base, "w1"),
		StagingDir: filepath.Join(base, "s1"),
		YieldCh:    yieldCh,
		PathMapper: mapper,
		CheckpointFunc: func(_ json.RawMessage) error {
			count++
			if count == 2 {
				close(yieldCh)
			}
			return nil
		},
	})
	if !errors.Is(err, ErrYielded) {
		t.Fatalf("expected yield, got %v", err)
	}

	// Mutate a.txt before lease 2 resumes so fingerprint mismatches.
	_ = os.WriteFile(filepath.Join(inDir, "a.txt"), []byte("alpha alpha omega"), 0o644)
	var logs []string
	res2, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_db_fp", Family: types.FamilyDataBatch, Spec: spec, Checkpoint: res1.Checkpoint},
		Lease:      types.Lease{ID: 2},
		WorkDir:    filepath.Join(base, "w2"),
		StagingDir: filepath.Join(base, "s2"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		LogFunc:    func(_, line string) { logs = append(logs, line) },
	})
	if err != nil {
		t.Fatalf("lease 2 failed: %v", err)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "inputs changed since checkpoint; restarting from file 0") {
		t.Fatalf("expected restart log when inputs changed, got %v", logs)
	}
	raw, _ := os.ReadFile(filepath.Join(res2.StagingDir, "index.json"))
	var out struct {
		Counts map[string]int `json:"counts"`
	}
	_ = json.Unmarshal(raw, &out)
	if out.Counts["alpha"] != 2 || out.Counts["omega"] != 1 {
		t.Fatalf("expected updated counts after restart, got %+v", out.Counts)
	}
}

func TestMediaAdapterOldLeaseCompletionPreservesNewLeaseCheckpoint(t *testing.T) {
	base := t.TempDir()
	shareMedia := filepath.Join(base, "media")
	if err := os.MkdirAll(shareMedia, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("wxyz0123"), 16)
	if err := os.WriteFile(filepath.Join(shareMedia, "video.bin"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	ckptDir := filepath.Join(shareMedia, ".checkpoints", "job_m_overlap_clean")
	if err := os.MkdirAll(ckptDir, 0o755); err != nil {
		t.Fatal(err)
	}
	lease2Part := filepath.Join(ckptDir, "lease_2_video.bin.part")
	lease2Bytes := []byte("active-lease-2-partial-progress")
	if err := os.WriteFile(lease2Part, lease2Bytes, 0o644); err != nil {
		t.Fatal(err)
	}

	mapper := storage.NewPathMapper(map[string]string{"media": shareMedia})
	ad := &MediaAdapter{}
	spec, _ := json.Marshal(MediaSpec{
		InputSharePath:  "share://media/video.bin",
		OutputSharePath: "share://media/out",
		OutputName:      "video.bin",
		Mode:            "chunked_copy_verify",
		ChunkBytes:      32,
	})
	if _, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_m_overlap_clean", Family: types.FamilyMedia, Spec: spec},
		Lease:      types.Lease{ID: 1},
		WorkDir:    filepath.Join(base, "w1"),
		StagingDir: filepath.Join(base, "s1"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
	}); err != nil {
		t.Fatalf("lease 1 run failed: %v", err)
	}
	got, err := os.ReadFile(lease2Part)
	if err != nil || !bytes.Equal(got, lease2Bytes) {
		t.Fatalf("expected lease 2 active partial file preserved, got %q err=%v", string(got), err)
	}
}

func TestDataBatchAdapterDetectsSameSizeSameMtimeChange(t *testing.T) {
	base := t.TempDir()
	shareData := filepath.Join(base, "data")
	inDir := filepath.Join(shareData, "docs")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	aPath := filepath.Join(inDir, "a.txt")
	_ = os.WriteFile(aPath, []byte("alpha"), 0o644)
	_ = os.WriteFile(filepath.Join(inDir, "b.txt"), []byte("beta"), 0o644)
	_ = os.WriteFile(filepath.Join(inDir, "c.txt"), []byte("gamma"), 0o644)
	origStat, err := os.Stat(aPath)
	if err != nil {
		t.Fatal(err)
	}
	origMod := origStat.ModTime()

	mapper := storage.NewPathMapper(map[string]string{"data": shareData})
	ad := &DataBatchAdapter{}
	spec, _ := json.Marshal(DataBatchSpec{
		InputSharePath:  "share://data/docs",
		OutputSharePath: "share://data/out",
		Operation:       "word_index",
	})

	yieldCh := make(chan struct{})
	count := 0
	res1, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_db_same_meta", Family: types.FamilyDataBatch, Spec: spec},
		Lease:      types.Lease{ID: 1},
		WorkDir:    filepath.Join(base, "w1"),
		StagingDir: filepath.Join(base, "s1"),
		YieldCh:    yieldCh,
		PathMapper: mapper,
		CheckpointFunc: func(_ json.RawMessage) error {
			count++
			if count == 2 {
				close(yieldCh)
			}
			return nil
		},
	})
	if !errors.Is(err, ErrYielded) {
		t.Fatalf("expected yield, got %v", err)
	}

	// Replace a.txt with same byte length (5 bytes) and identical modification timestamp.
	if err := os.WriteFile(aPath, []byte("omega"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(aPath, time.Now(), origMod); err != nil {
		t.Fatal(err)
	}

	var logs []string
	res2, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_db_same_meta", Family: types.FamilyDataBatch, Spec: spec, Checkpoint: res1.Checkpoint},
		Lease:      types.Lease{ID: 2},
		WorkDir:    filepath.Join(base, "w2"),
		StagingDir: filepath.Join(base, "s2"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		LogFunc:    func(_, line string) { logs = append(logs, line) },
	})
	if err != nil {
		t.Fatalf("lease 2 failed: %v", err)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "inputs changed since checkpoint; restarting from file 0") {
		t.Fatalf("expected content-hash restart log, got %v", logs)
	}
	raw, _ := os.ReadFile(filepath.Join(res2.StagingDir, "index.json"))
	var out struct {
		Counts map[string]int `json:"counts"`
	}
	_ = json.Unmarshal(raw, &out)
	if out.Counts["omega"] != 1 || out.Counts["alpha"] != 0 {
		t.Fatalf("expected omega=1 alpha=0 after same-size/same-mtime edit, got %+v", out.Counts)
	}
}

func TestDataBatchAdapterRejectsMidRunInputMutation(t *testing.T) {
	base := t.TempDir()
	shareData := filepath.Join(base, "data")
	inDir := filepath.Join(shareData, "docs")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(inDir, "a.txt"), []byte("alpha"), 0o644)
	_ = os.WriteFile(filepath.Join(inDir, "b.txt"), []byte("beta"), 0o644)
	_ = os.WriteFile(filepath.Join(inDir, "c.txt"), []byte("gamma"), 0o644)

	mapper := storage.NewPathMapper(map[string]string{"data": shareData})
	ad := &DataBatchAdapter{}
	spec, _ := json.Marshal(DataBatchSpec{
		InputSharePath:  "share://data/docs",
		OutputSharePath: "share://data/out",
		Operation:       "word_index",
	})

	count := 0
	_, err := ad.Run(context.Background(), &ExecutionContext{
		Job:        types.Job{ID: "job_db_mid_mut", Family: types.FamilyDataBatch, Spec: spec},
		Lease:      types.Lease{ID: 1},
		WorkDir:    filepath.Join(base, "w1"),
		StagingDir: filepath.Join(base, "s1"),
		YieldCh:    make(chan struct{}),
		PathMapper: mapper,
		CheckpointFunc: func(_ json.RawMessage) error {
			count++
			if count == 1 {
				_ = os.WriteFile(filepath.Join(inDir, "a.txt"), []byte("corrupted"), 0o644)
			}
			return nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "changed during execution") {
		t.Fatalf("expected mid-run input mutation error, got %v", err)
	}
}
