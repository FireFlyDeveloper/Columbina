package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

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
