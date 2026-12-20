package updater

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestSignedUpdateApplyVerifyAndRollback(t *testing.T) {
	dir := t.TempDir()
	pub, priv, err := GenerateSigningKeypair()
	if err != nil {
		t.Fatal(err)
	}
	otherPub, _, err := GenerateSigningKeypair()
	if err != nil {
		t.Fatal(err)
	}

	target := filepath.Join(dir, "columbina-worker")
	candidate := filepath.Join(dir, "columbina-worker-v2")
	if err := os.WriteFile(target, []byte("binary-v1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(candidate, []byte("binary-v2"), 0o755); err != nil {
		t.Fatal(err)
	}

	manifest, err := SignBinary(candidate, "2.0.0", runtime.GOOS, runtime.GOARCH, priv)
	if err != nil {
		t.Fatalf("SignBinary: %v", err)
	}

	// Wrong public key rejected.
	if err := VerifyBinary(candidate, manifest, otherPub); err == nil {
		t.Fatal("expected verification failure with wrong key")
	}

	// Tampered binary rejected.
	tampered := filepath.Join(dir, "tampered")
	_ = os.WriteFile(tampered, []byte("binary-v2-evil"), 0o755)
	if err := VerifyBinary(tampered, manifest, pub); err == nil {
		t.Fatal("expected verification failure for tampered binary")
	}

	// Apply valid update.
	backup, err := ApplyUpdate(target, candidate, manifest, pub)
	if err != nil {
		t.Fatalf("ApplyUpdate: %v", err)
	}
	if _, err := os.Stat(backup); err != nil {
		t.Fatalf("expected backup file at %s", backup)
	}
	got, _ := os.ReadFile(target)
	if string(got) != "binary-v2" {
		t.Fatalf("got=%q want=binary-v2", got)
	}

	// Rollback restores v1.
	if err := Rollback(target); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	got, _ = os.ReadFile(target)
	if string(got) != "binary-v1" {
		t.Fatalf("after rollback got=%q want=binary-v1", got)
	}
}
