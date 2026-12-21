package storage

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"columbina/internal/types"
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
	if err := RestoreAbortedPromotion(dest, 21, manifest); err != nil {
		t.Fatalf("RestoreAbortedPromotion: %v", err)
	}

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
	var bakName string
	entriesBefore, err := os.ReadDir(dest)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entriesBefore {
		if containsSub(ent.Name(), "a.txt.columbina_bak_22_") {
			bakName = ent.Name()
			break
		}
	}
	if bakName == "" {
		t.Fatal("expected run-token-scoped backup left on disk after simulated crash")
	}

	if err := CleanupCommittedPromotion(dest, 22, manifest); err != nil {
		t.Fatalf("CleanupCommittedPromotion: %v", err)
	}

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
	if _, err := os.Stat(filepath.Join(dest, bakName)); !os.IsNotExist(err) {
		t.Fatalf("expected backup %s removed after cleanup, err=%v", bakName, err)
	}
}

func TestPromoteSecondFailureDuringRetryRollsBackFirstAttemptOutputs(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_retry_rb", 31)
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging, "a.txt"), []byte("new-a"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "aa_new.txt"), []byte("brand-new"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "z.txt"), []byte("last"), 0o644)

	dest := filepath.Join(base, "dest_retry_rb")
	if err := os.MkdirAll(dest, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("orig-a"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, "keep.txt"), []byte("keep"), 0o644)

	manifest, err := BuildManifest("job_retry_rb", 31, staging, "small_http", "", dest)
	if err != nil {
		t.Fatal(err)
	}

	origCrash := stagePublishCrashHook
	origFail := stagePublishFailHook
	defer func() {
		stagePublishCrashHook = origCrash
		stagePublishFailHook = origFail
	}()

	// Attempt 1: crash after publishing a.txt (overwrite) and aa_new.txt (new file).
	stagePublishCrashHook = func(stage, relPath string) bool {
		return stage == "after_entry" && relPath == "aa_new.txt"
	}
	if err := PromoteRecoverable(staging, dest, manifest); err == nil {
		t.Fatal("expected simulated crash on attempt 1")
	}
	if _, err := os.Stat(filepath.Join(dest, "aa_new.txt")); err != nil {
		t.Fatalf("expected aa_new.txt published by attempt 1, err=%v", err)
	}

	// Attempt 2: fail on a.txt BEFORE reaching aa_new.txt.
	stagePublishCrashHook = nil
	stagePublishFailHook = func(stage, relPath string) error {
		if stage == "before_entry" && relPath == "a.txt" {
			return errors.New("injected retry failure before aa_new.txt")
		}
		return nil
	}
	if err := PromoteRecoverable(staging, dest, manifest); err == nil {
		t.Fatal("expected injected failure on attempt 2")
	}

	// Verify immediate rollback removed Attempt 1's aa_new.txt and restored orig-a.
	assertCleanAbortedDest := func(label string) {
		gotA, err := os.ReadFile(filepath.Join(dest, "a.txt"))
		if err != nil || string(gotA) != "orig-a" {
			t.Fatalf("%s: expected orig-a restored, got %q err=%v", label, string(gotA), err)
		}
		if _, err := os.Stat(filepath.Join(dest, "aa_new.txt")); !os.IsNotExist(err) {
			t.Fatalf("%s: expected Attempt 1 new file aa_new.txt deleted, err=%v", label, err)
		}
		gotKeep, err := os.ReadFile(filepath.Join(dest, "keep.txt"))
		if err != nil || string(gotKeep) != "keep" {
			t.Fatalf("%s: expected keep.txt untouched, got %q err=%v", label, string(gotKeep), err)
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
				t.Fatalf("%s: unexpected leftover artifact %q", label, name)
			}
		}
	}
	assertCleanAbortedDest("after retry rollback")
	if err := RestoreAbortedPromotion(dest, 31, manifest); err != nil {
		t.Fatalf("RestoreAbortedPromotion: %v", err)
	}
	assertCleanAbortedDest("after RestoreAbortedPromotion")
}

func TestPromoteIgnoresUnrelatedPreExistingBackupFile(t *testing.T) {
	// Case 1: Successful overwrite must NOT delete an unrelated pre-existing a.txt.columbina_bak_41 file.
	base := t.TempDir()
	staging1 := StagingDir(base, "job_unrelated_ok", 41)
	if err := os.MkdirAll(staging1, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging1, "a.txt"), []byte("updated-a"), 0o644)
	dest1 := filepath.Join(base, "dest_ok")
	if err := os.MkdirAll(dest1, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest1, "a.txt"), []byte("old-a"), 0o644)
	unrelated1 := filepath.Join(dest1, "a.txt.columbina_bak_41")
	_ = os.WriteFile(unrelated1, []byte("user-unrelated-backup"), 0o644)
	m1, err := BuildManifest("job_unrelated_ok", 41, staging1, "small_http", "", dest1)
	if err != nil {
		t.Fatal(err)
	}
	if err := PromoteRecoverable(staging1, dest1, m1); err != nil {
		t.Fatalf("PromoteRecoverable success case: %v", err)
	}
	if got, err := os.ReadFile(unrelated1); err != nil || string(got) != "user-unrelated-backup" {
		t.Fatalf("expected unrelated backup file preserved on success, got %q err=%v", string(got), err)
	}

	// Case 2: Failed promotion must restore REAL orig-a, NOT unrelated a.txt.columbina_bak_42.
	staging2 := StagingDir(base, "job_unrelated_rb", 42)
	if err := os.MkdirAll(staging2, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging2, "a.txt"), []byte("new-a"), 0o644)
	_ = os.WriteFile(filepath.Join(staging2, "b.txt"), []byte("collides-dir"), 0o644)
	dest2 := filepath.Join(base, "dest_rb")
	if err := os.MkdirAll(filepath.Join(dest2, "b.txt"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest2, "a.txt"), []byte("real-orig-a"), 0o644)
	unrelated2 := filepath.Join(dest2, "a.txt.columbina_bak_42")
	_ = os.WriteFile(unrelated2, []byte("wrong-unrelated-backup"), 0o644)
	m2, err := BuildManifest("job_unrelated_rb", 42, staging2, "small_http", "", dest2)
	if err != nil {
		t.Fatal(err)
	}
	if err := PromoteRecoverable(staging2, dest2, m2); err == nil {
		t.Fatal("expected promotion failure when b.txt collides with directory")
	}
	if got, err := os.ReadFile(filepath.Join(dest2, "a.txt")); err != nil || string(got) != "real-orig-a" {
		t.Fatalf("expected real-orig-a restored on rollback, got %q err=%v", string(got), err)
	}
	if got, err := os.ReadFile(unrelated2); err != nil || string(got) != "wrong-unrelated-backup" {
		t.Fatalf("expected unrelated backup file untouched on rollback, got %q err=%v", string(got), err)
	}
}

func TestPromoteRejectsDestinationSymlinks(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(base, "outside")
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	secretPath := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secretPath, []byte("do-not-overwrite"), 0o644); err != nil {
		t.Fatal(err)
	}

	// (a) Symlinked destination subdirectory escaping to outside.
	stagingSub := StagingDir(base, "job_sym_sub", 51)
	if err := os.MkdirAll(filepath.Join(stagingSub, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(stagingSub, "sub", "secret.txt"), []byte("pwned"), 0o644)
	destSub := filepath.Join(base, "dest_sub")
	if err := os.MkdirAll(destSub, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(destSub, "existing.txt"), []byte("keep"), 0o644)
	if err := os.Symlink(outside, filepath.Join(destSub, "sub")); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	mSub, err := BuildManifest("job_sym_sub", 51, stagingSub, "small_http", "", destSub)
	if err != nil {
		t.Fatal(err)
	}
	if err := PromoteRecoverable(stagingSub, destSub, mSub); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for symlinked destination subdir, got %v", err)
	}
	if got, _ := os.ReadFile(secretPath); string(got) != "do-not-overwrite" {
		t.Fatalf("outside secret modified via subdir symlink: %q", string(got))
	}

	// (b) Symlinked destination root pointing to outside.
	destRootLink := filepath.Join(base, "dest_root_link")
	if err := os.Symlink(outside, destRootLink); err != nil {
		t.Fatal(err)
	}
	stagingRoot := StagingDir(base, "job_sym_root", 52)
	_ = os.MkdirAll(stagingRoot, 0o755)
	_ = os.WriteFile(filepath.Join(stagingRoot, "secret.txt"), []byte("pwned"), 0o644)
	mRoot, err := BuildManifest("job_sym_root", 52, stagingRoot, "small_http", "", destRootLink)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckDestinationPromotable(destRootLink, "job_sym_root", 52); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal from CheckDestinationPromotable on root symlink, got %v", err)
	}
	if err := PromoteRecoverable(stagingRoot, destRootLink, mRoot); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for symlinked destination root, got %v", err)
	}
	if got, _ := os.ReadFile(secretPath); string(got) != "do-not-overwrite" {
		t.Fatalf("outside secret modified via root symlink: %q", string(got))
	}

	// (c) Symlinked target file inside non-empty dest.
	destFile := filepath.Join(base, "dest_file")
	_ = os.MkdirAll(destFile, 0o755)
	_ = os.WriteFile(filepath.Join(destFile, "existing.txt"), []byte("keep"), 0o644)
	if err := os.Symlink(secretPath, filepath.Join(destFile, "link.txt")); err != nil {
		t.Fatal(err)
	}
	stagingFile := StagingDir(base, "job_sym_file", 53)
	_ = os.MkdirAll(stagingFile, 0o755)
	_ = os.WriteFile(filepath.Join(stagingFile, "link.txt"), []byte("pwned"), 0o644)
	mFile, err := BuildManifest("job_sym_file", 53, stagingFile, "small_http", "", destFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := PromoteRecoverable(stagingFile, destFile, mFile); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for symlinked target file, got %v", err)
	}
	if got, _ := os.ReadFile(secretPath); string(got) != "do-not-overwrite" {
		t.Fatalf("outside secret modified via file symlink: %q", string(got))
	}
}

func TestRestoreAbortedPromotionPreservesJournalOnFailureAndRetries(t *testing.T) {
	base := t.TempDir()
	staging := StagingDir(base, "job_rb_err", 61)
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(staging, "a.txt"), []byte("new-a"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "aa_new.txt"), []byte("brand-new"), 0o644)
	_ = os.WriteFile(filepath.Join(staging, "z.txt"), []byte("last"), 0o644)

	dest := filepath.Join(base, "dest_rb_err")
	if err := os.MkdirAll(dest, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("orig-a"), 0o644)

	manifest, err := BuildManifest("job_rb_err", 61, staging, "small_http", "", dest)
	if err != nil {
		t.Fatal(err)
	}

	origCrash := stagePublishCrashHook
	origRem := restoreRemoveHook
	defer func() {
		stagePublishCrashHook = origCrash
		restoreRemoveHook = origRem
	}()

	stagePublishCrashHook = func(stage, relPath string) bool {
		return stage == "after_entry" && relPath == "aa_new.txt"
	}
	if err := PromoteRecoverable(staging, dest, manifest); err == nil {
		t.Fatal("expected simulated crash mid-loop")
	}
	stagePublishCrashHook = nil

	// Inject transient filesystem error removing aa_new.txt during rollback.
	aaPath := filepath.Join(dest, "aa_new.txt")
	restoreRemoveHook = func(path string) error {
		if path == aaPath {
			return errors.New("injected transient unlink error")
		}
		return os.Remove(path)
	}
	if err := RestoreAbortedPromotion(dest, 61, manifest); err == nil {
		t.Fatal("expected error when rollback fails to remove aa_new.txt")
	}
	// Journal MUST stay on disk so recovery can retry.
	jPath := PromotionJournalPath(dest, 61)
	if _, err := os.Stat(jPath); err != nil {
		t.Fatalf("expected promotion journal preserved after failed rollback, err=%v", err)
	}

	// Clear fault and retry rollback -> succeeds and cleans up journal.
	restoreRemoveHook = nil
	if err := RestoreAbortedPromotion(dest, 61, manifest); err != nil {
		t.Fatalf("expected retry rollback to succeed, got %v", err)
	}
	if gotA, err := os.ReadFile(filepath.Join(dest, "a.txt")); err != nil || string(gotA) != "orig-a" {
		t.Fatalf("expected orig-a restored after retry, got %q err=%v", string(gotA), err)
	}
	if _, err := os.Stat(aaPath); !os.IsNotExist(err) {
		t.Fatalf("expected aa_new.txt removed after retry, err=%v", err)
	}
	if _, err := os.Stat(jPath); !os.IsNotExist(err) {
		t.Fatalf("expected journal removed after clean retry, err=%v", err)
	}
}

func TestLegacyV1JournalForwardRecoverCleanupAndAbort(t *testing.T) {
	// Subtest A: forward recovery of a legacy v1 journal (v0.9.3/v0.9.4 format without run_token).
	t.Run("forward_recover", func(t *testing.T) {
		base := t.TempDir()
		staging := StagingDir(base, "job_leg_fwd", 71)
		_ = os.MkdirAll(staging, 0o755)
		_ = os.WriteFile(filepath.Join(staging, "a.txt"), []byte("new-a"), 0o644)
		_ = os.WriteFile(filepath.Join(staging, "b.txt"), []byte("new-b"), 0o644)

		dest := filepath.Join(base, "dest_fwd")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("new-a"), 0o644)
		_ = os.WriteFile(filepath.Join(dest, "a.txt.columbina_bak_71"), []byte("orig-a"), 0o644)
		legacyJSON := `{"job_id":"job_leg_fwd","lease_id":71,"entries":[{"rel_path":"a.txt","existed":true},{"rel_path":"b.txt","existed":false}]}`
		_ = os.WriteFile(PromotionJournalPath(dest, 71), []byte(legacyJSON), 0o644)

		m, err := BuildManifest("job_leg_fwd", 71, staging, "small_http", "", dest)
		if err != nil {
			t.Fatal(err)
		}
		if err := PromoteRecoverable(staging, dest, m); err != nil {
			t.Fatalf("PromoteRecoverable legacy v1 failed: %v", err)
		}
		if got, _ := os.ReadFile(filepath.Join(dest, "a.txt")); string(got) != "new-a" {
			t.Fatalf("expected new-a, got %q", string(got))
		}
		if got, _ := os.ReadFile(filepath.Join(dest, "b.txt")); string(got) != "new-b" {
			t.Fatalf("expected new-b, got %q", string(got))
		}
		if _, err := os.Stat(filepath.Join(dest, "a.txt.columbina_bak_71")); !os.IsNotExist(err) {
			t.Fatalf("expected legacy backup cleaned, err=%v", err)
		}
		if _, err := os.Stat(PromotionJournalPath(dest, 71)); !os.IsNotExist(err) {
			t.Fatalf("expected legacy journal cleaned, err=%v", err)
		}
	})

	// Subtest B: post-commit cleanup of a legacy v1 journal with marker already present.
	t.Run("post_commit_cleanup", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_clean")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-a"), 0o644)
		_ = os.WriteFile(filepath.Join(dest, "a.txt.columbina_bak_72"), []byte("old-a"), 0o644)
		_ = os.WriteFile(filepath.Join(dest, PromotedMarker), []byte("job_id=job_leg_clean\nlease_id=72\n"), 0o644)
		legacyJSON := `{"job_id":"job_leg_clean","lease_id":72,"entries":[{"rel_path":"a.txt","existed":true}]}`
		_ = os.WriteFile(PromotionJournalPath(dest, 72), []byte(legacyJSON), 0o644)

		if err := CleanupCommittedPromotion(dest, 72, nil); err != nil {
			t.Fatalf("CleanupCommittedPromotion legacy: %v", err)
		}
		if got, _ := os.ReadFile(filepath.Join(dest, "a.txt")); string(got) != "final-a" {
			t.Fatalf("expected final-a preserved, got %q", string(got))
		}
		if _, err := os.Stat(filepath.Join(dest, "a.txt.columbina_bak_72")); !os.IsNotExist(err) {
			t.Fatalf("expected legacy backup deleted, err=%v", err)
		}
		if _, err := os.Stat(PromotionJournalPath(dest, 72)); !os.IsNotExist(err) {
			t.Fatalf("expected legacy journal deleted, err=%v", err)
		}
	})

	// Subtest C: abort rollback of a legacy v1 journal restores old files and removes stranded new files.
	t.Run("abort_rollback", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_abort")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("partial-new-a"), 0o644)
		_ = os.WriteFile(filepath.Join(dest, "a.txt.columbina_bak_73"), []byte("orig-a"), 0o644)
		_ = os.WriteFile(filepath.Join(dest, "aa_new.txt"), []byte("stranded-new"), 0o644)
		legacyJSON := `{"job_id":"job_leg_abort","lease_id":73,"entries":[{"rel_path":"a.txt","existed":true},{"rel_path":"aa_new.txt","existed":false}]}`
		_ = os.WriteFile(PromotionJournalPath(dest, 73), []byte(legacyJSON), 0o644)

		m := &types.OutputManifest{JobID: "job_leg_abort", LeaseID: 73, Kind: "small_http"}
		if err := RestoreAbortedPromotion(dest, 73, m); err != nil {
			t.Fatalf("RestoreAbortedPromotion legacy v1 failed: %v", err)
		}
		if got, _ := os.ReadFile(filepath.Join(dest, "a.txt")); string(got) != "orig-a" {
			t.Fatalf("expected orig-a restored, got %q", string(got))
		}
		if _, err := os.Stat(filepath.Join(dest, "aa_new.txt")); !os.IsNotExist(err) {
			t.Fatalf("expected stranded aa_new.txt removed, err=%v", err)
		}
		if _, err := os.Stat(PromotionJournalPath(dest, 73)); !os.IsNotExist(err) {
			t.Fatalf("expected legacy journal removed, err=%v", err)
		}
	})
}

func TestLegacyEmptyJournalAndPreJournalStageCleanup(t *testing.T) {
	t.Run("empty_legacy_forward_and_abort", func(t *testing.T) {
		base := t.TempDir()
		staging := StagingDir(base, "job_leg_empty", 74)
		_ = os.MkdirAll(staging, 0o755)
		dest := filepath.Join(base, "dest_empty_fwd")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, "existing.txt"), []byte("keep"), 0o644)
		emptyJSON := `{"job_id":"job_leg_empty","lease_id":74,"entries":[]}`
		_ = os.WriteFile(PromotionJournalPath(dest, 74), []byte(emptyJSON), 0o644)

		m := &types.OutputManifest{JobID: "job_leg_empty", LeaseID: 74, Kind: "small_http"}
		if err := PromoteRecoverable(staging, dest, m); err != nil {
			t.Fatalf("PromoteRecoverable empty legacy v1 journal failed: %v", err)
		}
		if _, err := os.Stat(PromotionJournalPath(dest, 74)); !os.IsNotExist(err) {
			t.Fatalf("expected empty legacy journal cleaned after commit, err=%v", err)
		}

		destAbort := filepath.Join(base, "dest_empty_abort")
		_ = os.MkdirAll(destAbort, 0o755)
		_ = os.WriteFile(PromotionJournalPath(destAbort, 74), []byte(emptyJSON), 0o644)
		if err := RestoreAbortedPromotion(destAbort, 74, m); err != nil {
			t.Fatalf("RestoreAbortedPromotion empty legacy v1 journal failed: %v", err)
		}
		if _, err := os.Stat(PromotionJournalPath(destAbort, 74)); !os.IsNotExist(err) {
			t.Fatalf("expected empty legacy journal cleaned after abort, err=%v", err)
		}
	})

	t.Run("pre_journal_legacy_stage_cleanup", func(t *testing.T) {
		base := t.TempDir()
		staging := StagingDir(base, "job_leg_prej", 75)
		_ = os.MkdirAll(staging, 0o755)
		payloadA := []byte("verified-stage-payload-a")
		payloadB := []byte("verified-stage-payload-b")
		_ = os.WriteFile(filepath.Join(staging, "a.txt"), payloadA, 0o644)
		_ = os.WriteFile(filepath.Join(staging, "b.txt"), payloadB, 0o644)

		dest := filepath.Join(base, "dest_prej")
		_ = os.MkdirAll(dest, 0o755)
		m, err := BuildManifest("job_leg_prej", 75, staging, "small_http", "", dest)
		if err != nil {
			t.Fatal(err)
		}
		// Matching legacy stage file should be removed; non-matching unrelated file must stay intact.
		matchStage := filepath.Join(dest, "a.txt.columbina_stage_75")
		unrelatedStage := filepath.Join(dest, "b.txt.columbina_stage_75")
		_ = os.WriteFile(matchStage, payloadA, 0o644)
		_ = os.WriteFile(unrelatedStage, []byte("unrelated-user-file"), 0o644)

		if err := RestoreAbortedPromotion(dest, 75, m); err != nil {
			t.Fatalf("RestoreAbortedPromotion pre-journal failed: %v", err)
		}
		if _, err := os.Stat(matchStage); !os.IsNotExist(err) {
			t.Fatalf("expected verified legacy stage file removed, err=%v", err)
		}
		if got, err := os.ReadFile(unrelatedStage); err != nil || string(got) != "unrelated-user-file" {
			t.Fatalf("expected unrelated stage-named file preserved, got %q err=%v", string(got), err)
		}
	})
}

func TestCleanupAndRollbackRemoveStageAndMarkerTmpFiles(t *testing.T) {
	t.Run("abort_removes_stage_tmp", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_abort_tmp")
		_ = os.MkdirAll(dest, 0o755)
		stageRel := "a.txt.columbina_stage_81_tok81"
		stageTmpPath := filepath.Join(dest, stageRel+".columbina_tmp")
		markerTmpPath := filepath.Join(dest, PromotedMarker+".columbina_tmp")
		_ = os.WriteFile(stageTmpPath, []byte("partial-copy"), 0o644)
		_ = os.WriteFile(markerTmpPath, []byte("partial-marker"), 0o644)
		j := `{"job_id":"job_abort_tmp","lease_id":81,"run_token":"tok81","entries":[{"rel_path":"a.txt","existed":false,"stage_rel":"` + stageRel + `"}]}`
		_ = os.WriteFile(PromotionJournalPath(dest, 81), []byte(j), 0o644)

		m := &types.OutputManifest{JobID: "job_abort_tmp", LeaseID: 81, Kind: "small_http"}
		if err := RestoreAbortedPromotion(dest, 81, m); err != nil {
			t.Fatalf("RestoreAbortedPromotion: %v", err)
		}
		for _, p := range []string{stageTmpPath, markerTmpPath, PromotionJournalPath(dest, 81)} {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Fatalf("expected %s removed on abort, err=%v", p, err)
			}
		}
	})

	t.Run("commit_cleanup_fault_retains_journal_then_retries", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_commit_tmp")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-a"), 0o644)
		_ = os.WriteFile(filepath.Join(dest, PromotedMarker), []byte("job_id=job_commit_tmp\nlease_id=82\n"), 0o644)
		stageRel := "a.txt.columbina_stage_82_tok82"
		bakRel := "a.txt.columbina_bak_82_tok82"
		stageTmpPath := filepath.Join(dest, stageRel+".columbina_tmp")
		bakPath := filepath.Join(dest, bakRel)
		markerTmpPath := filepath.Join(dest, PromotedMarker+".columbina_tmp")
		_ = os.WriteFile(stageTmpPath, []byte("partial-copy"), 0o644)
		_ = os.WriteFile(bakPath, []byte("old-a"), 0o644)
		_ = os.WriteFile(markerTmpPath, []byte("partial-marker"), 0o644)
		jPath := PromotionJournalPath(dest, 82)
		j := `{"job_id":"job_commit_tmp","lease_id":82,"run_token":"tok82","entries":[{"rel_path":"a.txt","existed":true,"stage_rel":"` + stageRel + `","backup_rel":"` + bakRel + `"}]}`
		_ = os.WriteFile(jPath, []byte(j), 0o644)

		origRem := restoreRemoveHook
		defer func() { restoreRemoveHook = origRem }()
		restoreRemoveHook = func(path string) error {
			if path == bakPath {
				return errors.New("injected cleanup fault")
			}
			return os.Remove(path)
		}

		m := &types.OutputManifest{JobID: "job_commit_tmp", LeaseID: 82, Kind: "small_http"}
		if err := CleanupCommittedPromotion(dest, 82, m); err == nil {
			t.Fatal("expected error when post-commit cleanup fails")
		}
		if _, err := os.Stat(jPath); err != nil {
			t.Fatalf("expected journal retained when post-commit cleanup fails, err=%v", err)
		}

		restoreRemoveHook = nil
		if err := CleanupCommittedPromotion(dest, 82, m); err != nil {
			t.Fatalf("expected clean retry to succeed, got %v", err)
		}
		for _, p := range []string{bakPath, stageTmpPath, markerTmpPath, jPath} {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Fatalf("expected %s removed after cleanup retry, err=%v", p, err)
			}
		}
		if got, _ := os.ReadFile(filepath.Join(dest, "a.txt")); string(got) != "final-a" {
			t.Fatalf("expected final-a preserved, got %q", string(got))
		}
	})
}

func TestCleanupCommittedPromotionRetainsJournalWhenTempDirRemoveFails(t *testing.T) {
	base := t.TempDir()
	dest := filepath.Join(base, "dest_tmp_fault")
	_ = os.MkdirAll(dest, 0o755)
	_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-a"), 0o644)
	_ = os.WriteFile(filepath.Join(dest, PromotedMarker), []byte("job_id=job_tmp_fault\nlease_id=83\n"), 0o644)
	promTmp := PromotingTempDir(dest, 83)
	_ = os.MkdirAll(promTmp, 0o755)
	_ = os.WriteFile(filepath.Join(promTmp, "junk"), []byte("junk"), 0o644)
	jPath := PromotionJournalPath(dest, 83)
	j := `{"job_id":"job_tmp_fault","lease_id":83,"run_token":"tok83","entries":[{"rel_path":"a.txt","existed":false,"stage_rel":"a.txt.columbina_stage_83_tok83"}]}`
	_ = os.WriteFile(jPath, []byte(j), 0o644)

	origAll := restoreRemoveAllHook
	defer func() { restoreRemoveAllHook = origAll }()
	restoreRemoveAllHook = func(path string) error {
		if path == promTmp {
			return errors.New("injected temp dir remove error")
		}
		return os.RemoveAll(path)
	}

	m := &types.OutputManifest{JobID: "job_tmp_fault", LeaseID: 83, Kind: "small_http"}
	if err := CleanupCommittedPromotion(dest, 83, m); err == nil {
		t.Fatal("expected error when PromotingTempDir removal fails")
	}
	if _, err := os.Stat(jPath); err != nil {
		t.Fatalf("expected journal retained when PromotingTempDir removal fails, err=%v", err)
	}

	restoreRemoveAllHook = nil
	if err := CleanupCommittedPromotion(dest, 83, m); err != nil {
		t.Fatalf("expected clean retry to succeed, got %v", err)
	}
	if _, err := os.Stat(promTmp); !os.IsNotExist(err) {
		t.Fatalf("expected PromotingTempDir removed on retry, err=%v", err)
	}
	if _, err := os.Stat(jPath); !os.IsNotExist(err) {
		t.Fatalf("expected journal removed after clean retry, err=%v", err)
	}
}

func TestBuildAndVerifyManifestRejectsReservedPromotionNames(t *testing.T) {
	cases := []string{
		".columbina_journal_2.json",
		".COLUMBINA_JOURNAL_2.JSON",
		".columbina_promoted",
		"foo.columbina_bak_2",
		"sub/bar.columbina_stage_2",
		"baz.columbina_tmp",
	}
	for _, rel := range cases {
		staging := t.TempDir()
		full := filepath.Join(staging, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("collide"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := BuildManifest("job_res", 2, staging, "small_http", "", ""); !errors.Is(err, ErrReservedArtifactName) {
			t.Fatalf("BuildManifest(%q): expected ErrReservedArtifactName, got %v", rel, err)
		}
	}

	// Verify hand-crafted manifest targeting .columbina_journal_2.json is rejected by VerifyManifest and PromoteRecoverable.
	base := t.TempDir()
	staging := StagingDir(base, "job_hand", 2)
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	data := []byte("evil-journal-payload")
	if err := os.WriteFile(filepath.Join(staging, ".columbina_journal_2.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	digest, size, err := FileSHA256(filepath.Join(staging, ".columbina_journal_2.json"))
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(base, "dest_nonempty")
	if err := os.MkdirAll(dest, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dest, "existing.txt"), []byte("keep"), 0o644)
	badManifest, err := BuildManifest("job_hand", 2, t.TempDir(), "small_http", "", dest)
	if err != nil {
		t.Fatal(err)
	}
	badManifest.Entries = append(badManifest.Entries, badManifestEntry(".columbina_journal_2.json", size, digest))
	if err := VerifyManifest(staging, badManifest); !errors.Is(err, ErrReservedArtifactName) {
		t.Fatalf("VerifyManifest: expected ErrReservedArtifactName, got %v", err)
	}
	if err := PromoteRecoverable(staging, dest, badManifest); !errors.Is(err, ErrReservedArtifactName) {
		t.Fatalf("PromoteRecoverable: expected ErrReservedArtifactName, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, PromotedMarker)); !os.IsNotExist(err) {
		t.Fatalf("expected dest unpromoted after reserved filename rejection, err=%v", err)
	}
}

func badManifestEntry(rel string, size int64, digest string) types.ArtifactEntry {
	return types.ArtifactEntry{
		Name:      rel,
		Kind:      "small_http",
		RelPath:   rel,
		SizeBytes: size,
		SHA256:    digest,
	}
}

func TestSafeRemoveAllWithinRootRejectsSymlinksAndTraversal(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	outside := filepath.Join(base, "outside")
	if err := os.MkdirAll(filepath.Join(root, "normal", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "normal", "sub", "f.txt"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(outside, "job_1"), 0o755); err != nil {
		t.Fatal(err)
	}
	keepOutside := filepath.Join(outside, "job_1", "keep.txt")
	if err := os.WriteFile(keepOutside, []byte("precious"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Normal subdirectory removal works.
	if err := SafeRemoveAllWithinRoot(root, "normal/sub"); err != nil {
		t.Fatalf("expected normal removal to succeed, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "normal", "sub")); !os.IsNotExist(err) {
		t.Fatalf("expected normal/sub removed, err=%v", err)
	}

	// Traversal and root-level deletions are rejected.
	for _, bad := range []string{"", ".", "..", "../outside", "/abs/path"} {
		if err := SafeRemoveAllWithinRoot(root, bad); !errors.Is(err, ErrPathTraversal) {
			t.Fatalf("expected ErrPathTraversal for %q, got %v", bad, err)
		}
	}

	// Parent directory symlink is rejected and outside data stays intact.
	linkParent := filepath.Join(root, ".checkpoints")
	if err := os.Symlink(outside, linkParent); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := SafeRemoveAllWithinRoot(root, ".checkpoints/job_1"); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for parent symlink, got %v", err)
	}

	// Target symlink is rejected.
	linkTarget := filepath.Join(root, "job_link")
	if err := os.Symlink(filepath.Join(outside, "job_1"), linkTarget); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := SafeRemoveAllWithinRoot(root, "job_link"); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for target symlink, got %v", err)
	}

	// Root symlink is rejected.
	linkRoot := filepath.Join(base, "root_link")
	if err := os.Symlink(outside, linkRoot); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := SafeRemoveAllWithinRoot(linkRoot, "job_1"); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for root symlink, got %v", err)
	}

	if got, err := os.ReadFile(keepOutside); err != nil || string(got) != "precious" {
		t.Fatalf("outside file mutated or deleted: got=%q err=%v", string(got), err)
	}
}

func TestCleanupCommittedPromotionRetainsJournalWhenJournalTmpFailsAndCleansStandaloneJournalTmp(t *testing.T) {
	t.Run("journal_tmp_fault_retains_journal", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_jtmp")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-a"), 0o644)
		_ = os.WriteFile(filepath.Join(dest, PromotedMarker), []byte("job_id=job_jtmp\nlease_id=84\n"), 0o644)
		jPath := PromotionJournalPath(dest, 84)
		jTmp := jPath + ".columbina_tmp"
		_ = os.WriteFile(jPath, []byte(`{"job_id":"job_jtmp","lease_id":84,"run_token":"tok84","entries":[]}`), 0o644)
		_ = os.WriteFile(jTmp, []byte(`partial`), 0o644)

		origRem := restoreRemoveHook
		defer func() { restoreRemoveHook = origRem }()
		restoreRemoveHook = func(path string) error {
			if path == jTmp {
				return errors.New("injected journalTmp remove fault")
			}
			return os.Remove(path)
		}

		m := &types.OutputManifest{JobID: "job_jtmp", LeaseID: 84, Kind: "small_http"}
		if err := CleanupCommittedPromotion(dest, 84, m); err == nil {
			t.Fatal("expected error when journalTmp removal fails")
		}
		if _, err := os.Stat(jPath); err != nil {
			t.Fatalf("expected journalPath retained until journalTmp is removed, err=%v", err)
		}
		if _, err := os.Stat(jTmp); err != nil {
			t.Fatalf("expected journalTmp still present, err=%v", err)
		}

		restoreRemoveHook = nil
		if err := CleanupCommittedPromotion(dest, 84, m); err != nil {
			t.Fatalf("expected retry cleanup to succeed, got %v", err)
		}
		for _, p := range []string{jPath, jTmp} {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Fatalf("expected %s removed on retry, err=%v", p, err)
			}
		}
	})

	t.Run("standalone_journal_tmp_without_journal", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_jtmp_only")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-a"), 0o644)
		_ = os.WriteFile(filepath.Join(dest, PromotedMarker), []byte("job_id=job_jtmp_only\nlease_id=85\n"), 0o644)
		jTmp := PromotionJournalPath(dest, 85) + ".columbina_tmp"
		_ = os.WriteFile(jTmp, []byte(`orphan`), 0o644)

		m := &types.OutputManifest{JobID: "job_jtmp_only", LeaseID: 85, Kind: "small_http"}
		if err := CleanupCommittedPromotion(dest, 85, m); err != nil {
			t.Fatalf("expected standalone journalTmp cleanup to succeed, got %v", err)
		}
		if _, err := os.Stat(jTmp); !os.IsNotExist(err) {
			t.Fatalf("expected standalone journalTmp removed, err=%v", err)
		}
	})
}

func TestCleanupCommittedPromotionMarkerErrorsRetainRetryState(t *testing.T) {
	t.Run("transient_read_error_retains_journal_then_retries", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_merr")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, "a.txt"), []byte("final-a"), 0o644)
		markerPath := filepath.Join(dest, PromotedMarker)
		_ = os.WriteFile(markerPath, []byte("job_id=job_merr\nlease_id=91\n"), 0o644)
		jPath := PromotionJournalPath(dest, 91)
		_ = os.WriteFile(jPath, []byte(`{"job_id":"job_merr","lease_id":91,"run_token":"tok91","entries":[]}`), 0o644)

		origRead := markerReadHook
		defer func() { markerReadHook = origRead }()
		markerReadHook = func(path string) ([]byte, error) {
			if path == markerPath {
				return nil, errors.New("injected marker EIO")
			}
			return os.ReadFile(path)
		}

		m := &types.OutputManifest{JobID: "job_merr", LeaseID: 91, Kind: "small_http"}
		if err := CleanupCommittedPromotion(dest, 91, m); err == nil {
			t.Fatal("expected error on transient marker read failure")
		}
		if _, err := os.Stat(jPath); err != nil {
			t.Fatalf("expected journal retained on marker read error, err=%v", err)
		}

		markerReadHook = nil
		if err := CleanupCommittedPromotion(dest, 91, m); err != nil {
			t.Fatalf("expected retry after marker readable to succeed, got %v", err)
		}
		if _, err := os.Stat(jPath); !os.IsNotExist(err) {
			t.Fatalf("expected journal removed after retry, err=%v", err)
		}
	})

	t.Run("corrupt_marker_returns_error", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_mcorrupt")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, PromotedMarker), []byte("garbage"), 0o644)
		jPath := PromotionJournalPath(dest, 92)
		_ = os.WriteFile(jPath, []byte(`{"job_id":"job_mc","lease_id":92,"run_token":"tok92","entries":[]}`), 0o644)

		if err := CleanupCommittedPromotion(dest, 92, nil); err == nil {
			t.Fatal("expected error on corrupt marker")
		}
		if _, err := os.Stat(jPath); err != nil {
			t.Fatalf("expected journal retained on corrupt marker, err=%v", err)
		}
	})

	t.Run("missing_marker_with_leftover_artifacts_returns_error", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_mmiss")
		_ = os.MkdirAll(dest, 0o755)
		promTmp := PromotingTempDir(dest, 93)
		_ = os.MkdirAll(promTmp, 0o755)
		if err := CleanupCommittedPromotion(dest, 93, nil); err == nil {
			t.Fatal("expected error when marker missing while PromotingTempDir remains")
		}

		_ = os.RemoveAll(promTmp)
		jPath := PromotionJournalPath(dest, 93)
		_ = os.WriteFile(jPath, []byte(`{"job_id":"job_mm","lease_id":93,"run_token":"tok93","entries":[]}`), 0o644)
		if err := CleanupCommittedPromotion(dest, 93, nil); err == nil {
			t.Fatal("expected error when marker missing while journal remains")
		}
	})

	t.Run("missing_dest_without_artifacts_returns_nil", func(t *testing.T) {
		dest := filepath.Join(t.TempDir(), "does-not-exist")
		if err := CleanupCommittedPromotion(dest, 94, nil); err != nil {
			t.Fatalf("expected nil for absent dest with no artifacts, got %v", err)
		}
	})

	t.Run("different_lease_marker_leaves_dest_untouched", func(t *testing.T) {
		base := t.TempDir()
		dest := filepath.Join(base, "dest_other")
		_ = os.MkdirAll(dest, 0o755)
		_ = os.WriteFile(filepath.Join(dest, PromotedMarker), []byte("job_id=job_other\nlease_id=999\n"), 0o644)
		jPath := PromotionJournalPath(dest, 95)
		_ = os.WriteFile(jPath, []byte(`{"job_id":"job_other","lease_id":95,"run_token":"tok95","entries":[]}`), 0o644)

		if err := CleanupCommittedPromotion(dest, 95, nil); err != nil {
			t.Fatalf("expected nil when marker validly belongs to another lease, got %v", err)
		}
		if _, err := os.Stat(jPath); err != nil {
			t.Fatalf("expected files left untouched when marker belongs to another lease, err=%v", err)
		}
	})
}

func TestSafeRemoveAllWithinRootNestedSymlinksAndConcurrentSwap(t *testing.T) {
	t.Run("nested_symlink_unlinked_without_touching_target", func(t *testing.T) {
		base := t.TempDir()
		root := filepath.Join(base, "root")
		outside := filepath.Join(base, "outside")
		if err := os.MkdirAll(filepath.Join(root, "target", "sub"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(outside, 0o755); err != nil {
			t.Fatal(err)
		}
		precious := filepath.Join(outside, "precious.txt")
		if err := os.WriteFile(precious, []byte("precious"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "target", "sub", "data.txt"), []byte("tmp"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(precious, filepath.Join(root, "target", "evil_link")); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		if err := os.Symlink(outside, filepath.Join(root, "target", "sub", "dir_link")); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}

		if err := SafeRemoveAllWithinRoot(root, "target"); err != nil {
			t.Fatalf("expected nested dir cleanup with symlink entries to succeed, got %v", err)
		}
		if _, err := os.Stat(filepath.Join(root, "target")); !os.IsNotExist(err) {
			t.Fatalf("expected target removed, err=%v", err)
		}
		if got, err := os.ReadFile(precious); err != nil || string(got) != "precious" {
			t.Fatalf("outside file mutated or deleted: got=%q err=%v", string(got), err)
		}
	})

	t.Run("concurrent_parent_swap_never_deletes_outside", func(t *testing.T) {
		base := t.TempDir()
		root := filepath.Join(base, "root")
		outside := filepath.Join(base, "outside")
		realBackup := filepath.Join(base, "real_ckpts_bak")
		ckptsPath := filepath.Join(root, ".checkpoints")
		if err := os.MkdirAll(filepath.Join(root, ".checkpoints"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(outside, "job_race"), 0o755); err != nil {
			t.Fatal(err)
		}
		precious := filepath.Join(outside, "job_race", "precious.txt")
		if err := os.WriteFile(precious, []byte("precious"), 0o644); err != nil {
			t.Fatal(err)
		}

		// Probe symlink support before spawning swapper.
		probe := filepath.Join(base, "probe_link")
		if err := os.Symlink(outside, probe); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		_ = os.Remove(probe)

		done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				if err := os.Rename(ckptsPath, realBackup); err == nil {
					_ = os.Symlink(outside, ckptsPath)
					_ = os.Remove(ckptsPath)
					_ = os.Rename(realBackup, ckptsPath)
				}
			}
		}()

		for i := 0; i < 200; i++ {
			_ = os.MkdirAll(filepath.Join(root, ".checkpoints", "job_race"), 0o755)
			_ = SafeRemoveAllWithinRoot(root, ".checkpoints/job_race")
		}
		close(done)
		wg.Wait()

		if got, err := os.ReadFile(precious); err != nil || string(got) != "precious" {
			t.Fatalf("outside file mutated or deleted during concurrent swap: got=%q err=%v", string(got), err)
		}
	})
}

func containsSub(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
