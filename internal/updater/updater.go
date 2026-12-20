package updater

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// UpdateManifest binds a versioned binary checksum and platform metadata to an Ed25519 signature.
type UpdateManifest struct {
	Version   string    `json:"version"`
	GOOS      string    `json:"goos"`
	GOARCH    string    `json:"goarch"`
	SHA256    string    `json:"sha256"`
	SizeBytes int64     `json:"size_bytes"`
	SignedAt  time.Time `json:"signed_at"`
	Signature string    `json:"signature"`
}

func (m *UpdateManifest) canonicalPayload() []byte {
	return []byte(fmt.Sprintf("columbina-update-v1\nversion=%s\ngoos=%s\ngoarch=%s\nsha256=%s\nsize=%d\nsigned_at=%s\n",
		m.Version, m.GOOS, m.GOARCH, strings.ToLower(m.SHA256), m.SizeBytes, m.SignedAt.UTC().Format(time.RFC3339)))
}

// GenerateSigningKeypair generates an Ed25519 keypair for signing release binaries.
func GenerateSigningKeypair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// SignBinary hashes binaryPath and signs an UpdateManifest using priv.
func SignBinary(binaryPath, version, goos, goarch string, priv ed25519.PrivateKey) (*UpdateManifest, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return nil, errors.New("invalid Ed25519 private key size")
	}
	if goos == "" {
		goos = runtime.GOOS
	}
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	digest, size, err := fileHash(binaryPath)
	if err != nil {
		return nil, err
	}
	m := &UpdateManifest{
		Version:   version,
		GOOS:      goos,
		GOARCH:    goarch,
		SHA256:    digest,
		SizeBytes: size,
		SignedAt:  time.Now().UTC(),
	}
	sig := ed25519.Sign(priv, m.canonicalPayload())
	m.Signature = base64.StdEncoding.EncodeToString(sig)
	return m, nil
}

// VerifyBinary verifies the Ed25519 signature, OS/arch target, size, and SHA-256 of binaryPath.
func VerifyBinary(binaryPath string, manifest *UpdateManifest, pub ed25519.PublicKey) error {
	if manifest == nil {
		return errors.New("nil update manifest")
	}
	if len(pub) != ed25519.PublicKeySize {
		return errors.New("invalid Ed25519 public key size")
	}
	sig, err := base64.StdEncoding.DecodeString(manifest.Signature)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return errors.New("invalid signature encoding")
	}
	if !ed25519.Verify(pub, manifest.canonicalPayload(), sig) {
		return errors.New("update signature verification failed")
	}
	if manifest.GOOS != "" && manifest.GOOS != runtime.GOOS {
		return fmt.Errorf("update OS mismatch: manifest=%s host=%s", manifest.GOOS, runtime.GOOS)
	}
	if manifest.GOARCH != "" && manifest.GOARCH != runtime.GOARCH {
		return fmt.Errorf("update arch mismatch: manifest=%s host=%s", manifest.GOARCH, runtime.GOARCH)
	}
	digest, size, err := fileHash(binaryPath)
	if err != nil {
		return err
	}
	if size != manifest.SizeBytes {
		return fmt.Errorf("binary size mismatch: got %d want %d", size, manifest.SizeBytes)
	}
	if !strings.EqualFold(digest, manifest.SHA256) {
		return fmt.Errorf("binary sha256 mismatch: got %s want %s", digest, manifest.SHA256)
	}
	return nil
}

// ApplyUpdate verifies newBinaryPath, backs up targetBinaryPath to <target>.prev,
// and atomically swaps the new binary into place.
func ApplyUpdate(targetBinaryPath, newBinaryPath string, manifest *UpdateManifest, pub ed25519.PublicKey) (string, error) {
	if err := VerifyBinary(newBinaryPath, manifest, pub); err != nil {
		return "", err
	}
	targetStat, err := os.Stat(targetBinaryPath)
	if err != nil {
		return "", fmt.Errorf("stat target binary: %w", err)
	}
	backupPath := targetBinaryPath + ".prev"
	if err := copyFile(targetBinaryPath, backupPath, targetStat.Mode().Perm()); err != nil {
		return "", fmt.Errorf("backup existing binary: %w", err)
	}
	tmpPath := filepath.Join(filepath.Dir(targetBinaryPath), "."+filepath.Base(targetBinaryPath)+".update_tmp")
	if err := copyFile(newBinaryPath, tmpPath, targetStat.Mode().Perm()); err != nil {
		return "", fmt.Errorf("stage new binary: %w", err)
	}
	if err := os.Rename(tmpPath, targetBinaryPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("atomic swap binary: %w", err)
	}
	return backupPath, nil
}

// Rollback atomically restores <target>.prev over targetBinaryPath.
func Rollback(targetBinaryPath string) error {
	backupPath := targetBinaryPath + ".prev"
	st, err := os.Stat(backupPath)
	if err != nil {
		return fmt.Errorf("rollback backup not found: %w", err)
	}
	tmpPath := filepath.Join(filepath.Dir(targetBinaryPath), "."+filepath.Base(targetBinaryPath)+".rollback_tmp")
	if err := copyFile(backupPath, tmpPath, st.Mode().Perm()); err != nil {
		return fmt.Errorf("stage rollback binary: %w", err)
	}
	if err := os.Rename(tmpPath, targetBinaryPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("atomic rollback rename: %w", err)
	}
	return nil
}

// SaveManifest writes manifest JSON to path.
func SaveManifest(path string, m *UpdateManifest) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

// LoadManifest reads manifest JSON from path.
func LoadManifest(path string) (*UpdateManifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m UpdateManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func fileHash(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func copyFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
