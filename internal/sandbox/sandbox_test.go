//go:build linux

package sandbox

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLinuxNamespaceIsolatesOwnerSecretsAndRunsSampleCI(t *testing.T) {
	backends := DetectBackends()
	hasNS := false
	for _, b := range backends {
		if b == "linux_namespace" {
			hasNS = true
		}
	}
	if !hasNS {
		t.Fatalf("expected linux_namespace backend in %v", backends)
	}

	// Create canary secrets in host HOME/.ssh and host /tmp.
	homeDir, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	sshDir := filepath.Join(homeDir, ".ssh")
	_ = os.MkdirAll(sshDir, 0o700)
	sshCanary := filepath.Join(sshDir, "columbina_test_secret_key")
	if err := os.WriteFile(sshCanary, []byte("TOP_SECRET_SSH"), 0o600); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(sshCanary)

	tmpCanary := "/tmp/columbina_host_secret_env"
	if err := os.WriteFile(tmpCanary, []byte("SECRET_API_TOKEN=12345"), 0o600); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpCanary)

	workDir := t.TempDir()
	stagingDir := t.TempDir()

	// 1. Secret leak attempt MUST fail inside the sandbox.
	prep, err := Prepare(Config{
		Profile:          ProfileStrict,
		PreferredBackend: "linux_namespace",
		WorkDir:          workDir,
		StagingDir:       stagingDir,
		AllowNetwork:     false,
		Command:          []string{"/bin/sh", "-c", "cat " + sshCanary + " 2>&1; echo ---; cat " + tmpCanary + " 2>&1"},
	})
	if err != nil {
		t.Fatalf("Prepare secret test: %v", err)
	}
	defer prep.Cleanup()
	out, err := prep.Cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected secret read to fail inside sandbox, output=%s", string(out))
	}
	if strings.Contains(string(out), "TOP_SECRET_SSH") || strings.Contains(string(out), "SECRET_API_TOKEN") {
		t.Fatalf("SECRET LEAKED into sandbox output: %s", string(out))
	}

	// 2. Copy sample-ci-repo into workDir and run go test ./... inside sandbox.
	repoSrc := filepath.Join("..", "..", "examples", "sample-ci-repo")
	entries, err := os.ReadDir(repoSrc)
	if err != nil {
		t.Fatalf("read sample repo: %v", err)
	}
	for _, ent := range entries {
		srcFile, err := os.Open(filepath.Join(repoSrc, ent.Name()))
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(srcFile)
		srcFile.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(workDir, ent.Name()), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	prepCI, err := Prepare(Config{
		Profile:          ProfileStrict,
		PreferredBackend: "linux_namespace",
		WorkDir:          workDir,
		StagingDir:       stagingDir,
		AllowNetwork:     false,
		Command:          []string{"/bin/sh", "-c", "go test -v ./... | tee /staging/test-report.txt"},
	})
	if err != nil {
		t.Fatalf("Prepare CI test: %v", err)
	}
	defer prepCI.Cleanup()
	var buf bytes.Buffer
	prepCI.Cmd.Stdout = &buf
	prepCI.Cmd.Stderr = &buf
	if err := prepCI.Cmd.Run(); err != nil {
		t.Fatalf("sandboxed CI run failed: %v\noutput:\n%s", err, buf.String())
	}
	report, err := os.ReadFile(filepath.Join(stagingDir, "test-report.txt"))
	if err != nil {
		t.Fatalf("expected /staging/test-report.txt: %v", err)
	}
	if !strings.Contains(string(report), "PASS") {
		t.Fatalf("expected PASS in test report, got:\n%s", string(report))
	}
}
