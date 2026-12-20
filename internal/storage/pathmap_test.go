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
