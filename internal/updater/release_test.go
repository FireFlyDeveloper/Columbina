package updater

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestCompareSemverAndIsNewer(t *testing.T) {
	cases := []struct {
		cur    string
		latest string
		newer  bool
	}{
		{"v0.5.2", "v0.5.10", true},
		{"v0.5.10", "v0.5.2", false},
		{"v0.5.2", "v0.5.2", false},
		{"0.5.2", "v0.6.0", true},
		{"v0.6.0-rc.1", "v0.6.0", true},
		{"v0.6.0", "v0.6.0-rc.1", false},
		{"dev", "v0.5.2", true},
		{"", "v0.5.2", true},
		{"v0.5.2", "nightly", false},
	}
	for _, tc := range cases {
		if got := IsNewerVersion(tc.cur, tc.latest); got != tc.newer {
			t.Errorf("IsNewerVersion(%q, %q) = %v, want %v", tc.cur, tc.latest, got, tc.newer)
		}
	}
}

func TestParseSHA256Sums(t *testing.T) {
	validHash := strings.Repeat("a", 64)
	otherHash := strings.Repeat("b", 64)
	sums := fmt.Sprintf("# comment\r\n%s  dist/columbina-linux-amd64\r\n%s *columbina-windows-amd64.exe\r\n", validHash, otherHash)

	got, err := ParseSHA256Sums(sums, "columbina-linux-amd64")
	if err != nil || got != validHash {
		t.Fatalf("linux sum got=%q err=%v want=%q", got, err, validHash)
	}
	gotWin, err := ParseSHA256Sums(sums, "columbina-windows-amd64.exe")
	if err != nil || gotWin != otherHash {
		t.Fatalf("win sum got=%q err=%v want=%q", gotWin, err, otherHash)
	}
	if _, err := ParseSHA256Sums(sums, "missing-file"); err == nil {
		t.Fatal("expected error for missing file")
	}
}

func dummyBinary(goos string, payload string) []byte {
	if goos == "windows" {
		return append([]byte("MZ\x90\x00"), []byte(payload)...)
	}
	return append([]byte{0x7f, 'E', 'L', 'F'}, []byte(payload)...)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestGitHubClientCheckAndDownloadApply(t *testing.T) {
	assetName, err := ExpectedAssetName(runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatal(err)
	}
	oldBin := dummyBinary(runtime.GOOS, "old-v0.5.1")
	newBin := dummyBinary(runtime.GOOS, "new-v0.6.0")
	sumsContent := fmt.Sprintf("%s  %s\n", sha256Hex(newBin), assetName)

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/" + DefaultRepo + "/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name":     "v0.6.0",
				"html_url":     srvURL + "/releases/v0.6.0",
				"body":         "Bug fixes and in-app updates.",
				"published_at": "2026-12-20T16:00:00Z",
				"assets": []map[string]any{
					{"name": assetName, "size": len(newBin), "browser_download_url": srvURL + "/download/" + assetName},
					{"name": "SHA256SUMS.txt", "size": len(sumsContent), "browser_download_url": srvURL + "/download/SHA256SUMS.txt"},
				},
			})
		case "/download/SHA256SUMS.txt":
			_, _ = w.Write([]byte(sumsContent))
		case "/download/" + assetName:
			_, _ = w.Write(newBin)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	cli := &GitHubClient{
		APIBase:           srv.URL,
		AllowInsecureHTTP: true,
	}

	check, err := cli.CheckLatest(context.Background(), "v0.5.1")
	if err != nil {
		t.Fatalf("CheckLatest: %v", err)
	}
	if !check.UpdateAvailable || check.LatestVersion != "v0.6.0" || check.AssetName != assetName {
		t.Fatalf("unexpected release check: %+v", check)
	}

	dir := t.TempDir()
	target := filepath.Join(dir, "columbina")
	if err := os.WriteFile(target, oldBin, 0o755); err != nil {
		t.Fatal(err)
	}

	var stages []string
	backup, err := cli.DownloadAndApply(context.Background(), check, target, func(s string) {
		stages = append(stages, s)
	})
	if err != nil {
		t.Fatalf("DownloadAndApply: %v", err)
	}
	if got, _ := os.ReadFile(target); string(got) != string(newBin) {
		t.Fatalf("updated binary mismatch")
	}
	if gotBak, _ := os.ReadFile(backup); string(gotBak) != string(oldBin) {
		t.Fatalf("backup binary mismatch")
	}
	if strings.Join(stages, ",") != "downloading,verifying,applying" {
		t.Fatalf("unexpected stages: %v", stages)
	}

	// Reject checksum mismatch.
	badSums := fmt.Sprintf("%s  %s\n", strings.Repeat("0", 64), assetName)
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sums" {
			_, _ = w.Write([]byte(badSums))
			return
		}
		_, _ = w.Write(newBin)
	}))
	defer badSrv.Close()
	badCheck := *check
	badCheck.AssetURL = badSrv.URL + "/bin"
	badCheck.ChecksumsURL = badSrv.URL + "/sums"
	if _, err := cli.DownloadAndApply(context.Background(), &badCheck, target, nil); err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("expected SHA-256 failure, got %v", err)
	}

	// Reject bad executable magic bytes even with matching checksum.
	notExec := []byte("<html>404 Not Found</html>")
	htmlSums := fmt.Sprintf("%s  %s\n", sha256Hex(notExec), assetName)
	htmlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sums" {
			_, _ = w.Write([]byte(htmlSums))
			return
		}
		_, _ = w.Write(notExec)
	}))
	defer htmlSrv.Close()
	htmlCheck := *check
	htmlCheck.AssetURL = htmlSrv.URL + "/bin"
	htmlCheck.ChecksumsURL = htmlSrv.URL + "/sums"
	if _, err := cli.DownloadAndApply(context.Background(), &htmlCheck, target, nil); err == nil || !strings.Contains(err.Error(), "executable") {
		t.Fatalf("expected executable header failure, got %v", err)
	}
}
