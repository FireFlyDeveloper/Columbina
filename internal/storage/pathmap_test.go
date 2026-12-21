package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPathMapperResolveAndTraversal(t *testing.T) {
	root := t.TempDir()
	mapper := NewPathMapper(map[string]string{
		"media": root,
	})

	mount, local, rel, err := mapper.Resolve("share://media/clips/intro.mp4")
	if err != nil {
		t.Fatalf("Resolve valid: %v", err)
	}
	if mount != "media" || rel != "clips/intro.mp4" {
		t.Fatalf("unexpected mount=%q rel=%q", mount, rel)
	}
	want := filepath.Join(root, "clips", "intro.mp4")
	if local != want {
		t.Fatalf("local=%q want=%q", local, want)
	}

	if _, _, _, err := mapper.Resolve("share://unmounted/file.bin"); !errors.Is(err, ErrMountNotMapped) {
		t.Fatalf("expected ErrMountNotMapped, got %v", err)
	}
	if _, _, _, err := mapper.Resolve("/local/path/file.bin"); !errors.Is(err, ErrNotSharedPath) {
		t.Fatalf("expected ErrNotSharedPath, got %v", err)
	}
	if _, _, _, err := mapper.Resolve("share://media/../../etc/passwd"); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal, got %v", err)
	}
	if err := mapper.VerifyMounts([]string{"media"}); err != nil {
		t.Fatalf("VerifyMounts media: %v", err)
	}
	if err := mapper.VerifyMounts([]string{"missing"}); err == nil {
		t.Fatal("expected VerifyMounts missing to fail")
	}
}

func TestManifestAndAtomicPromote(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_1", 2)
	if err := os.MkdirAll(filepath.Join(staging, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "sub", "out.txt"), []byte("hello columbina"), 0o644); err != nil {
		t.Fatal(err)
	}

	manifest, err := BuildManifest("job_1", 2, staging, "small_http", "", filepath.Join(base, "dest"))
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}
	if len(manifest.Entries) != 1 || manifest.Entries[0].RelPath != "sub/out.txt" {
		t.Fatalf("unexpected manifest entries: %+v", manifest.Entries)
	}

	// Tamper check fails closed.
	if err := os.WriteFile(filepath.Join(staging, "sub", "out.txt"), []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := VerifyManifest(staging, manifest); !errors.Is(err, ErrManifestMismatch) {
		t.Fatalf("expected ErrManifestMismatch, got %v", err)
	}

	// Restore and promote.
	if err := os.WriteFile(filepath.Join(staging, "sub", "out.txt"), []byte("hello columbina"), 0o644); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(base, "dest")
	if err := AtomicPromote(staging, dest, manifest); err != nil {
		t.Fatalf("AtomicPromote: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dest, "sub", "out.txt"))
	if err != nil || string(got) != "hello columbina" {
		t.Fatalf("unexpected promoted content: %q err=%v", got, err)
	}
	if _, err := os.Stat(staging); !os.IsNotExist(err) {
		t.Fatalf("expected staging dir removed after promotion, err=%v", err)
	}

	// Second promotion to same dest rejected.
	if err := os.MkdirAll(filepath.Join(staging, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "sub", "out.txt"), []byte("hello columbina"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := AtomicPromote(staging, dest, manifest); !errors.Is(err, ErrAlreadyPromoted) {
		t.Fatalf("expected ErrAlreadyPromoted, got %v", err)
	}
}

func TestIsNetworkFilesystemLocalTemp(t *testing.T) {
	isNet, fsType, err := IsNetworkFilesystem(t.TempDir())
	if err != nil {
		t.Fatalf("IsNetworkFilesystem: %v", err)
	}
	if isNet {
		t.Fatalf("expected temp dir to be local, got net=%v type=%s", isNet, fsType)
	}
}

func TestPromoteRecoverableIdempotentAndCrashSafe(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_rec", 7)
	if err := os.MkdirAll(filepath.Join(staging, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "sub", "data.bin"), []byte("payload-123"), 0o644); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(base, "artifacts", "job_rec")
	manifest, err := BuildManifest("job_rec", 7, staging, "small_http", "", dest)
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}

	// Simulate leftover sibling temp dir from an interrupted attempt.
	staleTmp := PromotingTempDir(dest, 7)
	if err := os.MkdirAll(staleTmp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staleTmp, "junk"), []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := PromoteRecoverable(staging, dest, manifest); err != nil {
		t.Fatalf("PromoteRecoverable first: %v", err)
	}
	// Staging must remain intact until DB finalization deletes it.
	if _, err := os.Stat(filepath.Join(staging, "sub", "data.bin")); err != nil {
		t.Fatalf("expected staging preserved for DB recovery, err=%v", err)
	}
	// Marker matches (job_rec, 7).
	mJob, mLease, ok := ReadPromotionMarker(dest)
	if !ok || mJob != "job_rec" || mLease != 7 {
		t.Fatalf("unexpected marker: job=%q lease=%d ok=%v", mJob, mLease, ok)
	}
	// Re-running PromoteRecoverable for the same (job, lease) is idempotent.
	if err := PromoteRecoverable(staging, dest, manifest); err != nil {
		t.Fatalf("expected idempotent retry success, got %v", err)
	}
	if err := CheckDestinationPromotable(dest, "job_rec", 7); err != nil {
		t.Fatalf("expected same lease promotable, got %v", err)
	}
	// Different lease MUST be rejected with ErrAlreadyPromoted.
	if err := CheckDestinationPromotable(dest, "job_rec", 8); !errors.Is(err, ErrAlreadyPromoted) {
		t.Fatalf("expected ErrAlreadyPromoted for different lease, got %v", err)
	}
}

func TestPromoteNonEmptyDestinationRollbackOnFailure(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_rb", 9)
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging, "a.txt"), []byte("artifact-a"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "b.txt"), []byte("artifact-b"), 0o644)

	dest := filepath.Join(base, "dest_nonempty")
	if err := os.MkdirAll(filepath.Join(dest, "b.txt"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest, "existing.txt"), []byte("keep-me"), 0o644)

	manifest, err := BuildManifest("job_rb", 9, staging, "small_http", "", dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := PromoteRecoverable(staging, dest, manifest); err == nil {
		t.Fatal("expected promotion failure when b.txt collides with directory")
	}
	if _, err := os.Stat(filepath.Join(dest, "a.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected a.txt rolled back on failure, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, PromotedMarker)); !os.IsNotExist(err) {
		t.Fatalf("expected no promotion marker after rollback, err=%v", err)
	}
	got, err := os.ReadFile(filepath.Join(dest, "existing.txt"))
	if err != nil || string(got) != "keep-me" {
		t.Fatalf("expected existing unrelated file untouched, got %q err=%v", string(got), err)
	}
}

func TestPromoteNonEmptyDestinationRollbackPreservesExistingFiles(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_rb_preserve", 11)
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging, "a.txt"), []byte("replacement-a"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "aa_new.txt"), []byte("new-aa"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "b.txt"), []byte("colliding-b"), 0o644)

	dest := filepath.Join(base, "dest_preserve")
	if err := os.MkdirAll(filepath.Join(dest, "b.txt"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("original-a-precious"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, "existing.txt"), []byte("keep-me"), 0o644)

	manifest, err := BuildManifest("job_rb_preserve", 11, staging, "small_http", "", dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := PromoteRecoverable(staging, dest, manifest); err == nil {
		t.Fatal("expected promotion failure when b.txt collides with directory")
	}

	gotA, err := os.ReadFile(filepath.Join(dest, "a.txt"))
	if err != nil || string(gotA) != "original-a-precious" {
		t.Fatalf("expected pre-existing a.txt restored verbatim, got %q err=%v", string(gotA), err)
	}
	if _, err := os.Stat(filepath.Join(dest, "aa_new.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected newly staged aa_new.txt removed on rollback, err=%v", err)
	}
	gotExisting, err := os.ReadFile(filepath.Join(dest, "existing.txt"))
	if err != nil || string(gotExisting) != "keep-me" {
		t.Fatalf("expected unrelated existing.txt untouched, got %q err=%v", string(gotExisting), err)
	}
	entries, err := os.ReadDir(dest)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		name := ent.Name()
		if name == PromotedMarker ||
			filepath.Ext(name) == ".columbina_tmp" ||
			len(name) > len(".columbina_stage_") && (containsSub(name, ".columbina_stage_") || containsSub(name, ".columbina_bak_")) ||
			containsSub(name, ".columbina_journal_") {
			t.Fatalf("unexpected leftover promotion artifact %q in dest", name)
		}
	}
}

func TestPromoteNonEmptyDestinationOverwriteSuccessCleansBackups(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_ov_ok", 12)
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging, "a.txt"), []byte("updated-a"), 0o644)

	dest := filepath.Join(base, "dest_overwrite")
	if err := os.MkdirAll(dest, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("old-a"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, "other.txt"), []byte("still-here"), 0o644)

	manifest, err := BuildManifest("job_ov_ok", 12, staging, "small_http", "", dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := PromoteRecoverable(staging, dest, manifest); err != nil {
		t.Fatalf("PromoteRecoverable overwrite: %v", err)
	}
	gotA, err := os.ReadFile(filepath.Join(dest, "a.txt"))
	if err != nil || string(gotA) != "updated-a" {
		t.Fatalf("expected updated a.txt, got %q err=%v", string(gotA), err)
	}
	if mJob, mLease, ok := ReadPromotionMarker(dest); !ok || mJob != "job_ov_ok" || mLease != 12 {
		t.Fatalf("unexpected marker: job=%q lease=%d ok=%v", mJob, mLease, ok)
	}
	entries, err := os.ReadDir(dest)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		name := ent.Name()
		if containsSub(name, ".columbina_bak_") || containsSub(name, ".columbina_stage_") || containsSub(name, ".columbina_journal_") {
			t.Fatalf("expected backup/stage/journal files cleaned after commit, found %q", name)
		}
	}
}

func TestPromoteCrashMidLoopAbortRemovesNewFilesAndRestoresExisting(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_crash_mid", 21)
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging, "a.txt"), []byte("new-a"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "aa_new.txt"), []byte("brand-new"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "z.txt"), []byte("last"), 0o644)

	dest := filepath.Join(base, "dest_crash_mid")
	if err := os.MkdirAll(dest, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("orig-a"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, "keep.txt"), []byte("keep"), 0o644)

	manifest, err := BuildManifest("job_crash_mid", 21, staging, "small_http", "", dest)
	if err != nil {
		t.Fatal(err)
	}

	origHook := stagePublishCrashHook
	stagePublishCrashHook = func(stage, relPath string) bool {
		return stage == "after_entry" && relPath == "aa_new.txt"
	}
	defer func() { stagePublishCrashHook = origHook }()

	if err := PromoteRecoverable(staging, dest, manifest); err == nil {
		t.Fatal("expected simulated crash error mid-loop")
	}

	// Confirm mid-crash state actually left both replacement a.txt and new aa_new.txt on disk.
	if got, _ := os.ReadFile(filepath.Join(dest, "a.txt")); string(got) != "new-a" {
		t.Fatalf("expected mid-crash replacement a.txt, got %q", string(got))
	}
	if _, err := os.Stat(filepath.Join(dest, "aa_new.txt")); err != nil {
		t.Fatalf("expected mid-crash new aa_new.txt present before recovery, err=%v", err)
	}

	// Simulate staging lost before recovery, then run RestoreAbortedPromotion.
	_ = os.RemoveAll(staging)
	RestoreAbortedPromotion(dest, 21, manifest)

	gotA, err := os.ReadFile(filepath.Join(dest, "a.txt"))
	if err != nil || string(gotA) != "orig-a" {
		t.Fatalf("expected orig-a restored after abort, got %q err=%v", string(gotA), err)
	}
	if _, err := os.Stat(filepath.Join(dest, "aa_new.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected stranded newly created aa_new.txt removed after abort, err=%v", err)
	}
	gotKeep, err := os.ReadFile(filepath.Join(dest, "keep.txt"))
	if err != nil || string(gotKeep) != "keep" {
		t.Fatalf("expected keep.txt untouched, got %q err=%v", string(gotKeep), err)
	}
	entries, err := os.ReadDir(dest)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		name := ent.Name()
		if name == PromotedMarker ||
			containsSub(name, ".columbina_bak_") ||
			containsSub(name, ".columbina_stage_") ||
			containsSub(name, ".columbina_journal_") {
			t.Fatalf("unexpected leftover promotion artifact %q after abort", name)
		}
	}
}

func TestPromoteCrashAfterMarkerCleanupRemovesBackupsAndJournal(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_crash_mark", 22)
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging, "a.txt"), []byte("updated-a"), 0o644)

	dest := filepath.Join(base, "dest_crash_mark")
	if err := os.MkdirAll(dest, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("old-a"), 0o644)

	manifest, err := BuildManifest("job_crash_mark", 22, staging, "small_http", "", dest)
	if err != nil {
		t.Fatal(err)
	}

	origHook := stagePublishCrashHook
	stagePublishCrashHook = func(stage, _ string) bool {
		return stage == "after_marker"
	}
	defer func() { stagePublishCrashHook = origHook }()

	if err := PromoteRecoverable(staging, dest, manifest); err == nil {
		t.Fatal("expected simulated crash error after marker")
	}

	if _, _, ok := ReadPromotionMarker(dest); !ok {
		t.Fatal("expected promotion marker committed on disk")
	}
	if _, err := os.Stat(PromotionJournalPath(dest, 22)); err != nil {
		t.Fatalf("expected journal left on disk after simulated crash, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, "a.txt.columbina_bak_22")); err != nil {
		t.Fatalf("expected backup left on disk after simulated crash, err=%v", err)
	}

	CleanupCommittedPromotion(dest, 22, manifest)

	gotA, err := os.ReadFile(filepath.Join(dest, "a.txt"))
	if err != nil || string(gotA) != "updated-a" {
		t.Fatalf("expected updated-a preserved after cleanup, got %q err=%v", string(gotA), err)
	}
	if _, _, ok := ReadPromotionMarker(dest); !ok {
		t.Fatal("expected promotion marker preserved after cleanup")
	}
	if _, err := os.Stat(PromotionJournalPath(dest, 22)); !os.IsNotExist(err) {
		t.Fatalf("expected journal removed after cleanup, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, "a.txt.columbina_bak_22")); !os.IsNotExist(err) {
		t.Fatalf("expected backup removed after cleanup, err=%v", err)
	}
}

func containsSub(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
