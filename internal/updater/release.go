package updater

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultRepo is the canonical GitHub repository hosting Columbina releases.
	DefaultRepo = "FireFlyDeveloper/Columbina"
	// DefaultAPIBase is the GitHub REST API origin.
	DefaultAPIBase = "https://api.github.com"
	// MaxBinaryBytes caps downloaded release binaries at 100 MiB.
	MaxBinaryBytes = 100 << 20

	maxChecksumsBytes = 1 << 20
	maxNotesRunes     = 2000
)

// ReleaseCheck captures the result of checking GitHub Releases for a newer binary.
type ReleaseCheck struct {
	CurrentVersion  string    `json:"current_version"`
	LatestVersion   string    `json:"latest_version,omitempty"`
	UpdateAvailable bool      `json:"update_available"`
	ReleaseURL      string    `json:"release_url,omitempty"`
	ReleaseNotes    string    `json:"release_notes,omitempty"`
	PublishedAt     string    `json:"published_at,omitempty"`
	AssetName       string    `json:"asset_name,omitempty"`
	AssetURL        string    `json:"asset_url,omitempty"`
	AssetSize       int64     `json:"asset_size,omitempty"`
	ChecksumsURL    string    `json:"checksums_url,omitempty"`
	CheckedAt       time.Time `json:"checked_at"`
}

// GitHubClient checks GitHub Releases and performs SHA-256-verified self-updates.
type GitHubClient struct {
	Repo              string
	APIBase           string
	HTTPClient        *http.Client
	GOOS              string
	GOARCH            string
	AllowInsecureHTTP bool
}

type githubRelease struct {
	TagName     string        `json:"tag_name"`
	HTMLURL     string        `json:"html_url"`
	Body        string        `json:"body"`
	PublishedAt string        `json:"published_at"`
	Draft       bool          `json:"draft"`
	Prerelease  bool          `json:"prerelease"`
	Assets      []githubAsset `json:"assets"`
}

type githubAsset struct {
	Name               string `json:"name"`
	Size               int64  `json:"size"`
	BrowserDownloadURL string `json:"browser_download_url"`
}

func (c *GitHubClient) repo() string {
	if c != nil && strings.TrimSpace(c.Repo) != "" {
		return strings.TrimSpace(c.Repo)
	}
	return DefaultRepo
}

func (c *GitHubClient) apiBase() string {
	if c != nil && strings.TrimSpace(c.APIBase) != "" {
		return strings.TrimRight(strings.TrimSpace(c.APIBase), "/")
	}
	return DefaultAPIBase
}

func (c *GitHubClient) targetPlatform() (string, string) {
	goos := runtime.GOOS
	goarch := runtime.GOARCH
	if c != nil && c.GOOS != "" {
		goos = c.GOOS
	}
	if c != nil && c.GOARCH != "" {
		goarch = c.GOARCH
	}
	return goos, goarch
}

func (c *GitHubClient) allowHTTP() bool {
	return c != nil && c.AllowInsecureHTTP
}

func (c *GitHubClient) httpClient(timeout time.Duration) *http.Client {
	if c != nil && c.HTTPClient != nil {
		return c.HTTPClient
	}
	return &http.Client{Timeout: timeout}
}

func (c *GitHubClient) validateURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid URL %q: %w", raw, err)
	}
	if u.Scheme == "https" {
		return nil
	}
	if u.Scheme == "http" && c.allowHTTP() {
		return nil
	}
	return fmt.Errorf("refusing non-HTTPS update URL: %s", raw)
}

// ExpectedAssetName returns the GitHub Release filename for the given OS/arch pair.
func ExpectedAssetName(goos, goarch string) (string, error) {
	switch goos {
	case "linux":
		return "columbina-linux-" + goarch, nil
	case "windows":
		return "columbina-windows-" + goarch + ".exe", nil
	default:
		return "", fmt.Errorf("unsupported platform for in-app update: %s/%s", goos, goarch)
	}
}

type parsedSemver struct {
	major int
	minor int
	patch int
	pre   string
}

func parseSemver(v string) (parsedSemver, bool) {
	s := strings.TrimSpace(v)
	s = strings.TrimPrefix(s, "v")
	s = strings.TrimPrefix(s, "V")
	if s == "" {
		return parsedSemver{}, false
	}
	if idx := strings.IndexByte(s, '+'); idx >= 0 {
		s = s[:idx]
	}
	var pre string
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		pre = s[idx+1:]
		s = s[:idx]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return parsedSemver{}, false
	}
	maj, err := strconv.Atoi(parts[0])
	if err != nil || maj < 0 {
		return parsedSemver{}, false
	}
	min, err := strconv.Atoi(parts[1])
	if err != nil || min < 0 {
		return parsedSemver{}, false
	}
	pat, err := strconv.Atoi(parts[2])
	if err != nil || pat < 0 {
		return parsedSemver{}, false
	}
	return parsedSemver{major: maj, minor: min, patch: pat, pre: pre}, true
}

// CompareSemver compares two semantic versions (with optional leading "v" and "-prerelease").
// Returns -1 if a < b, 0 if equal, 1 if a > b, and ok=false if either value is not semver.
func CompareSemver(a, b string) (int, bool) {
	pa, okA := parseSemver(a)
	pb, okB := parseSemver(b)
	if !okA || !okB {
		return 0, false
	}
	if pa.major != pb.major {
		if pa.major < pb.major {
			return -1, true
		}
		return 1, true
	}
	if pa.minor != pb.minor {
		if pa.minor < pb.minor {
			return -1, true
		}
		return 1, true
	}
	if pa.patch != pb.patch {
		if pa.patch < pb.patch {
			return -1, true
		}
		return 1, true
	}
	if pa.pre == pb.pre {
		return 0, true
	}
	if pa.pre == "" {
		return 1, true
	}
	if pb.pre == "" {
		return -1, true
	}
	if pa.pre < pb.pre {
		return -1, true
	}
	return 1, true
}

// IsNewerVersion returns true when latest is a newer release than current.
// Development or empty builds treat any valid semver release as newer.
func IsNewerVersion(current, latest string) bool {
	if _, ok := parseSemver(latest); !ok {
		return false
	}
	cur := strings.TrimSpace(current)
	if cur == "" || strings.EqualFold(cur, "dev") {
		return true
	}
	cmp, ok := CompareSemver(cur, latest)
	return ok && cmp < 0
}

// ParseSHA256Sums extracts the expected SHA-256 hex digest for filename from SHA256SUMS.txt content.
func ParseSHA256Sums(content, filename string) (string, error) {
	want := filepath.Base(strings.TrimSpace(filename))
	for _, rawLine := range strings.Split(content, "\n") {
		line := strings.TrimSpace(strings.TrimSuffix(rawLine, "\r"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		digest := strings.ToLower(fields[0])
		if len(digest) != 64 {
			continue
		}
		if _, err := hex.DecodeString(digest); err != nil {
			continue
		}
		name := strings.TrimPrefix(fields[1], "*")
		name = strings.TrimPrefix(name, "./")
		if name == want || filepath.Base(name) == want {
			return digest, nil
		}
	}
	return "", fmt.Errorf("checksum for %s not found in SHA256SUMS.txt", want)
}

// CheckLatest queries GitHub Releases for the latest release and matches the host asset.
func (c *GitHubClient) CheckLatest(ctx context.Context, currentVersion string) (*ReleaseCheck, error) {
	endpoint := c.apiBase() + "/repos/" + c.repo() + "/releases/latest"
	if err := c.validateURL(endpoint); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	uaVer := strings.TrimSpace(currentVersion)
	if uaVer == "" {
		uaVer = "dev"
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "Columbina/"+uaVer)

	resp, err := c.httpClient(15 * time.Second).Do(req)
	if err != nil {
		return nil, fmt.Errorf("check latest release: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("GitHub API returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}

	var rel githubRelease
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&rel); err != nil {
		return nil, fmt.Errorf("decode GitHub release: %w", err)
	}

	goos, goarch := c.targetPlatform()
	wantAsset, assetErr := ExpectedAssetName(goos, goarch)
	check := &ReleaseCheck{
		CurrentVersion:  currentVersion,
		LatestVersion:   rel.TagName,
		UpdateAvailable: IsNewerVersion(currentVersion, rel.TagName),
		ReleaseURL:      rel.HTMLURL,
		ReleaseNotes:    trimRunes(strings.TrimSpace(rel.Body), maxNotesRunes),
		PublishedAt:     rel.PublishedAt,
		CheckedAt:       time.Now().UTC(),
	}
	if assetErr == nil {
		check.AssetName = wantAsset
		for _, asset := range rel.Assets {
			if asset.Name == wantAsset {
				check.AssetURL = asset.BrowserDownloadURL
				check.AssetSize = asset.Size
			} else if asset.Name == "SHA256SUMS.txt" {
				check.ChecksumsURL = asset.BrowserDownloadURL
			}
		}
	}
	return check, nil
}

// DownloadAndApply downloads the release binary and SHA256SUMS.txt, verifies the SHA-256 digest
// and executable magic bytes, and replaces targetExePath while preserving a .prev backup.
func (c *GitHubClient) DownloadAndApply(ctx context.Context, check *ReleaseCheck, targetExePath string, onStage func(stage string)) (string, error) {
	if check == nil {
		return "", errors.New("missing release metadata")
	}
	if check.AssetName == "" || check.AssetURL == "" {
		return "", fmt.Errorf("no release binary found for %s/%s in %s", runtime.GOOS, runtime.GOARCH, check.LatestVersion)
	}
	if check.ChecksumsURL == "" {
		return "", errors.New("release is missing SHA256SUMS.txt; refusing unverified update")
	}
	if err := c.validateURL(check.AssetURL); err != nil {
		return "", err
	}
	if err := c.validateURL(check.ChecksumsURL); err != nil {
		return "", err
	}

	if onStage == nil {
		onStage = func(string) {}
	}

	// Stage on the same filesystem/volume as targetExePath so os.Rename succeeds atomically.
	tmpPath := tempUpdatePath(targetExePath)
	outFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return "", fmt.Errorf("cannot write update in %s (move Columbina to a writable folder or update manually): %w", filepath.Dir(targetExePath), err)
	}
	cleanupTmp := true
	defer func() {
		_ = outFile.Close()
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	onStage("downloading")
	sumsText, err := c.fetchText(ctx, check.ChecksumsURL, maxChecksumsBytes)
	if err != nil {
		return "", fmt.Errorf("download SHA256SUMS.txt: %w", err)
	}
	expectedHash, err := ParseSHA256Sums(sumsText, check.AssetName)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, check.AssetURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "Columbina/"+check.CurrentVersion)
	resp, err := c.httpClient(5 * time.Minute).Do(req)
	if err != nil {
		return "", fmt.Errorf("download release binary: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("binary download returned %s", resp.Status)
	}

	hasher := sha256.New()
	limited := io.LimitReader(resp.Body, MaxBinaryBytes+1)
	written, err := io.Copy(io.MultiWriter(outFile, hasher), limited)
	if err != nil {
		return "", fmt.Errorf("write update binary: %w", err)
	}
	if written <= 0 {
		return "", errors.New("downloaded binary is empty")
	}
	if written > MaxBinaryBytes {
		return "", fmt.Errorf("downloaded binary exceeds maximum size (%d bytes)", MaxBinaryBytes)
	}
	if err := outFile.Sync(); err != nil {
		return "", fmt.Errorf("sync update binary: %w", err)
	}
	if err := outFile.Close(); err != nil {
		return "", fmt.Errorf("close update binary: %w", err)
	}

	onStage("verifying")
	actualHash := hex.EncodeToString(hasher.Sum(nil))
	if !strings.EqualFold(actualHash, expectedHash) {
		return "", fmt.Errorf("SHA-256 verification failed: got %s want %s", actualHash, expectedHash)
	}
	goos, _ := c.targetPlatform()
	if err := verifyExecutableHeader(tmpPath, goos); err != nil {
		return "", err
	}

	onStage("applying")
	backupPath, err := replaceExecutable(targetExePath, tmpPath)
	if err != nil {
		return "", err
	}
	cleanupTmp = false
	return backupPath, nil
}

// CleanupStaleTemp removes any leftover staging file created by an interrupted update.
func CleanupStaleTemp(targetExePath string) {
	if targetExePath == "" {
		return
	}
	_ = os.Remove(tempUpdatePath(targetExePath))
}

func tempUpdatePath(targetExePath string) string {
	return filepath.Join(filepath.Dir(targetExePath), "."+filepath.Base(targetExePath)+".update_tmp")
}

func (c *GitHubClient) fetchText(ctx context.Context, rawURL string, limit int64) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "Columbina-Updater")
	resp, err := c.httpClient(30 * time.Second).Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %s", resp.Status)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func verifyExecutableHeader(path, goos string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	var hdr [4]byte
	n, err := io.ReadFull(f, hdr[:])
	if err != nil {
		return fmt.Errorf("read executable header: %w", err)
	}
	switch goos {
	case "linux":
		if n < 4 || hdr[0] != 0x7f || hdr[1] != 'E' || hdr[2] != 'L' || hdr[3] != 'F' {
			return errors.New("downloaded file is not a valid Linux ELF executable")
		}
	case "windows":
		if n < 2 || hdr[0] != 'M' || hdr[1] != 'Z' {
			return errors.New("downloaded file is not a valid Windows PE executable")
		}
	}
	return nil
}

func trimRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "..."
}
