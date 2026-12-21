package storage

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"columbina/internal/types"
)

const (
	ShareScheme    = "share://"
	PromotedMarker = ".columbina_promoted"
)

var (
	ErrNotSharedPath    = errors.New("path must use share://<mount>/... logical shared storage URI")
	ErrMountNotMapped   = errors.New("logical storage mount is not mapped on this host")
	ErrPathTraversal    = errors.New("path escapes root boundary")
	ErrAlreadyPromoted      = errors.New("destination already has promoted outputs")
	ErrManifestMismatch     = errors.New("output manifest verification failed")
	ErrReservedArtifactName = errors.New("artifact path uses a reserved Columbina promotion filename")
)

// IsReservedPromotionPath reports whether relPath contains any segment that collides with
// Columbina's internal promotion markers, journals, staging files, backups, or temp files.
func IsReservedPromotionPath(relPath string) bool {
	slashed := filepath.ToSlash(filepath.Clean(filepath.FromSlash(relPath)))
	for _, seg := range strings.Split(slashed, "/") {
		low := strings.ToLower(seg)
		if low == "" || low == "." {
			continue
		}
		if low == PromotedMarker ||
			strings.HasPrefix(low, ".columbina_journal_") ||
			strings.Contains(low, ".columbina_stage_") ||
			strings.Contains(low, ".columbina_bak_") ||
			strings.Contains(low, ".columbina_promoting_") ||
			strings.HasSuffix(low, ".columbina_tmp") {
			return true
		}
	}
	return false
}

// PathMapper maps logical shared storage mount names (e.g. "media") to local OS paths.
type PathMapper struct {
	mounts map[string]string
}

// NewPathMapper constructs a PathMapper with cleaned absolute mount roots.
func NewPathMapper(mounts map[string]string) *PathMapper {
	clean := make(map[string]string, len(mounts))
	for k, v := range mounts {
		key := strings.ToLower(strings.TrimSpace(k))
		val := strings.TrimSpace(v)
		if key == "" || val == "" {
			continue
		}
		clean[key] = filepath.Clean(val)
	}
	return &PathMapper{mounts: clean}
}

// MountNames returns a sorted list of configured logical mount names.
func (m *PathMapper) MountNames() []string {
	if m == nil {
		return nil
	}
	names := make([]string, 0, len(m.mounts))
	for k := range m.mounts {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// AvailableMountNames returns sorted logical mount names that currently exist as directories on disk.
func (m *PathMapper) AvailableMountNames() []string {
	if m == nil {
		return nil
	}
	names := make([]string, 0, len(m.mounts))
	for k, root := range m.mounts {
		if st, err := os.Stat(root); err == nil && st.IsDir() {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	return names
}

// MountRoot returns the local root directory for a logical mount name.
func (m *PathMapper) MountRoot(mountName string) (string, bool) {
	if m == nil {
		return "", false
	}
	root, ok := m.mounts[strings.ToLower(strings.TrimSpace(mountName))]
	return root, ok
}

// AllRoots returns a copy of all configured mount root paths.
func (m *PathMapper) AllRoots() map[string]string {
	out := make(map[string]string)
	if m == nil {
		return out
	}
	for k, v := range m.mounts {
		out[k] = v
	}
	return out
}

// ParseLogicalURI parses "share://<mount>/<rel>" without resolving to disk.
func ParseLogicalURI(logicalPath string) (mountName string, relPath string, err error) {
	raw := strings.TrimSpace(logicalPath)
	if !strings.HasPrefix(raw, ShareScheme) {
		return "", "", fmt.Errorf("%w: %q", ErrNotSharedPath, logicalPath)
	}
	rest := strings.TrimPrefix(raw, ShareScheme)
	// Normalize Windows separators if someone wrote them.
	rest = strings.ReplaceAll(rest, "\\", "/")
	if rest == "" {
		return "", "", fmt.Errorf("%w: empty mount in %q", ErrNotSharedPath, logicalPath)
	}
	parts := strings.SplitN(rest, "/", 2)
	mountName = strings.ToLower(strings.TrimSpace(parts[0]))
	if mountName == "" || mountName == "." || mountName == ".." {
		return "", "", fmt.Errorf("%w: invalid mount %q", ErrNotSharedPath, mountName)
	}
	if len(parts) == 2 {
		relPath = strings.TrimLeft(parts[1], "/")
	}
	// Reject traversal segments before joining.
	if relPath != "" {
		for _, seg := range strings.Split(relPath, "/") {
			if seg == ".." {
				return "", "", fmt.Errorf("%w: %q", ErrPathTraversal, logicalPath)
			}
		}
	}
	return mountName, relPath, nil
}

// Resolve translates share://<mount>/<rel> to a safe local filesystem path, failing closed
// if the mount is unmapped or if the path attempts traversal outside the mount root.
func (m *PathMapper) Resolve(logicalPath string) (mountName, localPath, relPath string, err error) {
	mountName, relPath, err = ParseLogicalURI(logicalPath)
	if err != nil {
		return "", "", "", err
	}
	root, ok := m.MountRoot(mountName)
	if !ok {
		return "", "", "", fmt.Errorf("%w: %q", ErrMountNotMapped, mountName)
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", "", "", fmt.Errorf("abs mount root: %w", err)
	}
	joined := absRoot
	if relPath != "" {
		joined = filepath.Join(absRoot, filepath.FromSlash(relPath))
	}
	absJoined, err := filepath.Abs(joined)
	if err != nil {
		return "", "", "", fmt.Errorf("abs target path: %w", err)
	}
	relCheck, err := filepath.Rel(absRoot, absJoined)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(os.PathSeparator)) {
		return "", "", "", fmt.Errorf("%w: %q escapes %q", ErrPathTraversal, logicalPath, absRoot)
	}
	return mountName, absJoined, filepath.ToSlash(relPath), nil
}

// VerifyMounts verifies every required logical mount is mapped and accessible as a directory.
func (m *PathMapper) VerifyMounts(required []string) error {
	for _, req := range required {
		name := strings.ToLower(strings.TrimSpace(req))
		if name == "" {
			continue
		}
		root, ok := m.MountRoot(name)
		if !ok {
			return fmt.Errorf("%w: %q", ErrMountNotMapped, name)
		}
		st, err := os.Stat(root)
		if err != nil {
			return fmt.Errorf("mount %q (%s) inaccessible: %w", name, root, err)
		}
		if !st.IsDir() {
			return fmt.Errorf("mount %q (%s) is not a directory", name, root)
		}
	}
	return nil
}

// StagingDir returns the lease-scoped fencing directory path: <baseDir>/.staging/<jobID>_<leaseID>.
func StagingDir(baseDir, jobID string, leaseID int64) string {
	return filepath.Join(baseDir, ".staging", fmt.Sprintf("%s_%d", sanitizeToken(jobID), leaseID))
}

// StagingRelPath returns the relative staging path string recorded on leases.
func StagingRelPath(jobID string, leaseID int64) string {
	return filepath.ToSlash(filepath.Join(".staging", fmt.Sprintf("%s_%d", sanitizeToken(jobID), leaseID)))
}

func sanitizeToken(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "unknown"
	}
	return b.String()
}

// BuildManifest walks stagingDir and builds a SHA-256 verified OutputManifest.
func BuildManifest(jobID string, leaseID int64, stagingDir, kind, logicalBase, destDir string) (*types.OutputManifest, error) {
	absStaging, err := filepath.Abs(stagingDir)
	if err != nil {
		return nil, err
	}
	entries := make([]types.ArtifactEntry, 0)
	err = filepath.WalkDir(absStaging, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink %q not allowed in staging", ErrPathTraversal, d.Name())
		}
		rel, err := filepath.Rel(absStaging, path)
		if err != nil {
			return err
		}
		if rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return fmt.Errorf("%w: %q", ErrPathTraversal, rel)
		}
		relSlash := filepath.ToSlash(rel)
		if IsReservedPromotionPath(relSlash) {
			return fmt.Errorf("%w: %q", ErrReservedArtifactName, relSlash)
		}
		digest, size, err := FileSHA256(path)
		if err != nil {
			return err
		}
		logicalPath := ""
		if logicalBase != "" {
			logicalPath = strings.TrimRight(logicalBase, "/") + "/" + relSlash
		}
		entries = append(entries, types.ArtifactEntry{
			Name:        relSlash,
			Kind:        kind,
			RelPath:     relSlash,
			LogicalPath: logicalPath,
			SizeBytes:   size,
			SHA256:      digest,
		})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("build manifest: %w", err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].RelPath < entries[j].RelPath })
	return &types.OutputManifest{
		JobID:          jobID,
		LeaseID:        leaseID,
		Kind:           kind,
		DestinationDir: destDir,
		StagingLogical: logicalBase,
		Entries:        entries,
		CreatedAt:      time.Now().UTC(),
	}, nil
}

// VerifyManifest validates every artifact listed in manifest exists inside stagingDir,
// does not escape stagingDir (via .. or symlinks), and matches exact byte size and SHA-256 digest.
func VerifyManifest(stagingDir string, manifest *types.OutputManifest) error {
	if manifest == nil {
		return fmt.Errorf("%w: nil manifest", ErrManifestMismatch)
	}
	absStaging, err := filepath.Abs(stagingDir)
	if err != nil {
		return err
	}
	for _, entry := range manifest.Entries {
		if entry.RelPath == "" {
			return fmt.Errorf("%w: empty rel_path", ErrManifestMismatch)
		}
		cleanRel := filepath.Clean(filepath.FromSlash(entry.RelPath))
		if filepath.IsAbs(cleanRel) || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
			return fmt.Errorf("%w: %q", ErrPathTraversal, entry.RelPath)
		}
		if IsReservedPromotionPath(entry.RelPath) {
			return fmt.Errorf("%w: %q", ErrReservedArtifactName, entry.RelPath)
		}
		full := filepath.Join(absStaging, cleanRel)
		relCheck, err := filepath.Rel(absStaging, full)
		if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(os.PathSeparator)) {
			return fmt.Errorf("%w: %q", ErrPathTraversal, entry.RelPath)
		}
		lst, err := os.Lstat(full)
		if err != nil {
			return fmt.Errorf("%w: missing artifact %q: %v", ErrManifestMismatch, entry.RelPath, err)
		}
		if lst.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink artifact %q forbidden", ErrPathTraversal, entry.RelPath)
		}
		if !lst.Mode().IsRegular() {
			return fmt.Errorf("%w: non-regular artifact %q", ErrManifestMismatch, entry.RelPath)
		}
		digest, size, err := FileSHA256(full)
		if err != nil {
			return fmt.Errorf("%w: hash %q: %v", ErrManifestMismatch, entry.RelPath, err)
		}
		if size != entry.SizeBytes {
			return fmt.Errorf("%w: size mismatch for %q: got %d want %d", ErrManifestMismatch, entry.RelPath, size, entry.SizeBytes)
		}
		if !strings.EqualFold(digest, entry.SHA256) {
			return fmt.Errorf("%w: sha256 mismatch for %q: got %s want %s", ErrManifestMismatch, entry.RelPath, digest, entry.SHA256)
		}
	}
	return nil
}

// ReadPromotionMarker parses job_id and lease_id from destDir/.columbina_promoted when present.
func ReadPromotionMarker(destDir string) (jobID string, leaseID int64, ok bool) {
	raw, err := os.ReadFile(filepath.Join(destDir, PromotedMarker))
	if err != nil {
		return "", 0, false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "job_id=") {
			jobID = strings.TrimPrefix(line, "job_id=")
		} else if strings.HasPrefix(line, "lease_id=") {
			leaseID, _ = strconv.ParseInt(strings.TrimPrefix(line, "lease_id="), 10, 64)
		}
	}
	return jobID, leaseID, jobID != "" && leaseID > 0
}

// CheckDestinationPromotable verifies destDir is not a symlink and has not already been promoted
// for a different job or lease.
func CheckDestinationPromotable(destDir, jobID string, leaseID int64) error {
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}
	if err := validateDestinationNoSymlinks(absDest, ""); err != nil {
		return err
	}
	if err := validateDestinationNoSymlinks(absDest, PromotedMarker); err != nil {
		return err
	}
	markerPath := filepath.Join(absDest, PromotedMarker)
	if _, err := os.Lstat(markerPath); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	mJob, mLease, ok := ReadPromotionMarker(absDest)
	if ok && mJob == jobID && mLease == leaseID {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrAlreadyPromoted, destDir)
}

// PromotionJournalPath returns the lease-scoped pre-write journal path inside destDir.
func PromotionJournalPath(destDir string, leaseID int64) string {
	absDest, _ := filepath.Abs(destDir)
	return filepath.Join(absDest, fmt.Sprintf(".columbina_journal_%d.json", leaseID))
}

type promotionJournalEntry struct {
	RelPath   string `json:"rel_path"`
	Existed   bool   `json:"existed"`
	StageRel  string `json:"stage_rel"`
	BackupRel string `json:"backup_rel,omitempty"`
}

type promotionJournal struct {
	JobID    string                  `json:"job_id"`
	LeaseID  int64                   `json:"lease_id"`
	RunToken string                  `json:"run_token"`
	Entries  []promotionJournalEntry `json:"entries"`
}

var stagePublishCrashHook func(stage string, relPath string) bool
var stagePublishFailHook func(stage string, relPath string) error
var restoreRenameHook func(src, dst string) error
var restoreRemoveHook func(path string) error
var restoreRemoveAllHook func(path string) error
var markerReadHook func(path string) ([]byte, error)

func doReadMarker(path string) ([]byte, error) {
	if markerReadHook != nil {
		return markerReadHook(path)
	}
	return os.ReadFile(path)
}

func readPromotionMarkerStrict(absDest string) (jobID string, leaseID int64, err error) {
	if err := validateDestinationNoSymlinks(absDest, PromotedMarker); err != nil {
		return "", 0, err
	}
	markerPath := filepath.Join(absDest, PromotedMarker)
	fi, err := os.Lstat(markerPath)
	if err != nil {
		return "", 0, err
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
		return "", 0, fmt.Errorf("%w: promotion marker %q is not a regular file", ErrPathTraversal, markerPath)
	}
	raw, err := doReadMarker(markerPath)
	if err != nil {
		return "", 0, err
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "job_id=") {
			jobID = strings.TrimPrefix(line, "job_id=")
		} else if strings.HasPrefix(line, "lease_id=") {
			leaseID, _ = strconv.ParseInt(strings.TrimPrefix(line, "lease_id="), 10, 64)
		}
	}
	if jobID == "" || leaseID <= 0 {
		return "", 0, fmt.Errorf("invalid promotion marker %q", markerPath)
	}
	return jobID, leaseID, nil
}

func doRestoreRename(src, dst string) error {
	if restoreRenameHook != nil {
		return restoreRenameHook(src, dst)
	}
	return os.Rename(src, dst)
}

func doRestoreRemove(path string) error {
	if restoreRemoveHook != nil {
		return restoreRemoveHook(path)
	}
	return os.Remove(path)
}

func doRestoreRemoveAll(path string) error {
	if restoreRemoveAllHook != nil {
		return restoreRemoveAllHook(path)
	}
	return os.RemoveAll(path)
}

func newPromotionToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// normalizeLoadedJournal validates an existing journal and upgrades legacy v1 journals (written by
// v0.9.3/v0.9.4 without run_token/stage_rel/backup_rel) in memory so interrupted pre-upgrade
// promotions can finish recovering or rolling back. V2 journals (run_token != "") require explicit
// stage_rel and backup_rel paths with zero fallback to legacy filenames.
func normalizeLoadedJournal(journal *promotionJournal, expectedJobID string, leaseID int64) error {
	if journal == nil {
		return errors.New("nil promotion journal")
	}
	if journal.LeaseID != leaseID || journal.JobID == "" || (expectedJobID != "" && journal.JobID != expectedJobID) {
		return fmt.Errorf("promotion journal does not match job=%s lease=%d", expectedJobID, leaseID)
	}
	if journal.RunToken == "" {
		if journal.Entries == nil {
			return fmt.Errorf("legacy promotion journal for lease=%d missing entries array", leaseID)
		}
		for i := range journal.Entries {
			je := &journal.Entries[i]
			if je.RelPath == "" {
				return fmt.Errorf("legacy promotion journal entry %d missing rel_path", i)
			}
			if je.StageRel == "" {
				je.StageRel = je.RelPath + fmt.Sprintf(".columbina_stage_%d", leaseID)
			}
			if je.Existed && je.BackupRel == "" {
				je.BackupRel = je.RelPath + fmt.Sprintf(".columbina_bak_%d", leaseID)
			}
		}
		return nil
	}
	for i := range journal.Entries {
		je := &journal.Entries[i]
		if je.RelPath == "" {
			return fmt.Errorf("promotion journal entry %d missing rel_path", i)
		}
		if je.StageRel == "" {
			return fmt.Errorf("promotion journal entry %q missing stage_rel", je.RelPath)
		}
		if je.Existed && je.BackupRel == "" {
			return fmt.Errorf("promotion journal entry %q marked existed without backup_rel", je.RelPath)
		}
	}
	return nil
}

func validateDestinationNoSymlinks(absDest, relPath string) error {
	if fi, err := os.Lstat(absDest); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: destination %q is a symlink", ErrPathTraversal, absDest)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if relPath == "" {
		return nil
	}
	cleanRel := filepath.Clean(filepath.FromSlash(relPath))
	if filepath.IsAbs(cleanRel) || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
		return fmt.Errorf("%w: %q", ErrPathTraversal, relPath)
	}
	segs := strings.Split(filepath.ToSlash(cleanRel), "/")
	cur := absDest
	for i, seg := range segs {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		fi, err := os.Lstat(cur)
		if os.IsNotExist(err) {
			break
		}
		if err != nil {
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: destination path %q traverses symlink %q", ErrPathTraversal, relPath, cur)
		}
		if i < len(segs)-1 && !fi.IsDir() {
			return fmt.Errorf("destination parent %q is not a directory", cur)
		}
	}
	return nil
}

// SafeRemoveAllWithinRoot recursively removes relPath strictly underneath root using pinned
// os.Root handles and os.SameFile identity checks so concurrent symlink swaps cannot escape root.
func SafeRemoveAllWithinRoot(root, relPath string) error {
	if strings.TrimSpace(root) == "" || strings.TrimSpace(relPath) == "" {
		return fmt.Errorf("%w: empty root or relative path", ErrPathTraversal)
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	cleanRel := filepath.Clean(filepath.FromSlash(relPath))
	if filepath.IsAbs(cleanRel) || cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
		return fmt.Errorf("%w: %q", ErrPathTraversal, relPath)
	}
	rfi, err := os.Lstat(absRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if rfi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: root %q is a symlink", ErrPathTraversal, absRoot)
	}
	if !rfi.IsDir() {
		return fmt.Errorf("root %q is not a directory", absRoot)
	}

	cur, err := os.OpenRoot(absRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer func() {
		if cur != nil {
			_ = cur.Close()
		}
	}()

	curDir, err := cur.Open(".")
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	curFi, err := curDir.Stat()
	_ = curDir.Close()
	if err != nil {
		return err
	}
	if !os.SameFile(rfi, curFi) {
		return fmt.Errorf("%w: root %q changed concurrently", ErrPathTraversal, absRoot)
	}

	rawSegs := strings.Split(filepath.ToSlash(cleanRel), "/")
	segs := make([]string, 0, len(rawSegs))
	for _, s := range rawSegs {
		if s == "" || s == "." {
			continue
		}
		segs = append(segs, s)
	}
	if len(segs) == 0 {
		return fmt.Errorf("%w: %q", ErrPathTraversal, relPath)
	}

	for _, seg := range segs[:len(segs)-1] {
		fi, err := cur.Lstat(seg)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: path %q traverses symlink segment %q", ErrPathTraversal, relPath, seg)
		}
		if !fi.IsDir() {
			return fmt.Errorf("parent segment %q in %q is not a directory", seg, relPath)
		}
		next, err := cur.OpenRoot(seg)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("%w: open %q: %v", ErrPathTraversal, seg, err)
		}
		nextDir, err := next.Open(".")
		if err != nil {
			_ = next.Close()
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		nextFi, err := nextDir.Stat()
		_ = nextDir.Close()
		if err != nil {
			_ = next.Close()
			return err
		}
		if !os.SameFile(fi, nextFi) {
			_ = next.Close()
			return fmt.Errorf("%w: path segment %q changed concurrently", ErrPathTraversal, seg)
		}
		_ = cur.Close()
		cur = next
	}

	leaf := segs[len(segs)-1]
	fi, err := cur.Lstat(leaf)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: target %q is a symlink", ErrPathTraversal, relPath)
	}
	if restoreRemoveAllHook != nil {
		return restoreRemoveAllHook(filepath.Join(absRoot, cleanRel))
	}
	if !fi.IsDir() {
		if err := cur.Remove(leaf); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	return removeDirInRoot(cur, leaf, fi)
}

func removeDirInRoot(parent *os.Root, name string, expectedFi os.FileInfo) error {
	childRoot, err := parent.OpenRoot(name)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("%w: open %q: %v", ErrPathTraversal, name, err)
	}
	d, err := childRoot.Open(".")
	if err != nil {
		_ = childRoot.Close()
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	childFi, err := d.Stat()
	if err != nil {
		_ = d.Close()
		_ = childRoot.Close()
		return err
	}
	if !os.SameFile(expectedFi, childFi) {
		_ = d.Close()
		_ = childRoot.Close()
		return fmt.Errorf("%w: directory %q changed concurrently", ErrPathTraversal, name)
	}
	entries, err := d.ReadDir(-1)
	_ = d.Close()
	if err != nil {
		_ = childRoot.Close()
		return err
	}
	for _, ent := range entries {
		entName := ent.Name()
		efi, err := childRoot.Lstat(entName)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			_ = childRoot.Close()
			return err
		}
		if efi.Mode()&os.ModeSymlink != 0 || !efi.IsDir() {
			if err := childRoot.Remove(entName); err != nil && !os.IsNotExist(err) {
				_ = childRoot.Close()
				return err
			}
			continue
		}
		if err := removeDirInRoot(childRoot, entName, efi); err != nil {
			_ = childRoot.Close()
			return err
		}
	}
	// Close childRoot before removing leaf so open directory handles never block removal on Windows.
	if err := childRoot.Close(); err != nil {
		return err
	}
	if err := parent.Remove(name); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// PromotingTempDir returns the sibling temporary directory used for two-phase promotion of leaseID.
func PromotingTempDir(destDir string, leaseID int64) string {
	absDest, _ := filepath.Abs(destDir)
	return fmt.Sprintf("%s.columbina_promoting_%d", absDest, leaseID)
}

// PromoteRecoverable performs crash-safe, idempotent staging-to-destination promotion without deleting
// stagingDir. Callers remove stagingDir only after the database commit completes.
func PromoteRecoverable(stagingDir, destDir string, manifest *types.OutputManifest) error {
	if manifest == nil {
		return fmt.Errorf("%w: nil manifest", ErrManifestMismatch)
	}
	markerPath := filepath.Join(destDir, PromotedMarker)
	if _, err := os.Stat(markerPath); err == nil {
		mJob, mLease, ok := ReadPromotionMarker(destDir)
		if ok && mJob == manifest.JobID && mLease == manifest.LeaseID {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrAlreadyPromoted, destDir)
	}
	if err := VerifyManifest(stagingDir, manifest); err != nil {
		return err
	}
	return stageAndPublish(stagingDir, destDir, manifest)
}

// AtomicPromote verifies the manifest inside stagingDir, ensures destDir has not already
// been promoted, atomically publishes outputs via a sibling temp directory, writes a promotion
// marker, and cleans up the staging directory.
func AtomicPromote(stagingDir, destDir string, manifest *types.OutputManifest) error {
	if err := VerifyManifest(stagingDir, manifest); err != nil {
		return err
	}
	markerPath := filepath.Join(destDir, PromotedMarker)
	if _, err := os.Stat(markerPath); err == nil {
		return fmt.Errorf("%w: %s", ErrAlreadyPromoted, destDir)
	}
	if err := stageAndPublish(stagingDir, destDir, manifest); err != nil {
		return err
	}
	absStaging, _ := filepath.Abs(stagingDir)
	_ = os.RemoveAll(absStaging)
	return nil
}

func stageAndPublish(stagingDir, destDir string, manifest *types.OutputManifest) error {
	absStaging, err := filepath.Abs(stagingDir)
	if err != nil {
		return err
	}
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(absDest), 0o755); err != nil {
		return fmt.Errorf("create dest parent dir: %w", err)
	}

	publishTmp := PromotingTempDir(absDest, manifest.LeaseID)
	_ = os.RemoveAll(publishTmp)
	if err := os.MkdirAll(publishTmp, 0o755); err != nil {
		return fmt.Errorf("create promoting temp dir: %w", err)
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.RemoveAll(publishTmp)
		}
	}()

	for _, entry := range manifest.Entries {
		src := filepath.Join(absStaging, filepath.FromSlash(entry.RelPath))
		tmpDst := filepath.Join(publishTmp, filepath.FromSlash(entry.RelPath))
		if err := os.MkdirAll(filepath.Dir(tmpDst), 0o755); err != nil {
			return fmt.Errorf("create temp artifact parent dir: %w", err)
		}
		if err := copyAndAtomicRename(src, tmpDst); err != nil {
			return fmt.Errorf("stage %q for promotion: %w", entry.RelPath, err)
		}
	}

	markerContent := fmt.Sprintf("job_id=%s\nlease_id=%d\npromoted_at=%s\n",
		manifest.JobID, manifest.LeaseID, time.Now().UTC().Format(time.RFC3339Nano))
	tmpMarker := filepath.Join(publishTmp, PromotedMarker)
	if err := writeSyncAndRename(tmpMarker+".columbina_tmp", tmpMarker, []byte(markerContent)); err != nil {
		return fmt.Errorf("write promoted marker: %w", err)
	}

	// Fast atomic swap when destination does not yet exist or is an empty directory.
	info, statErr := os.Lstat(absDest)
	if os.IsNotExist(statErr) {
		if err := os.Rename(publishTmp, absDest); err != nil {
			return fmt.Errorf("publish destination dir: %w", err)
		}
		syncDir(filepath.Dir(absDest))
		cleanupTmp = false
		return nil
	}
	if statErr != nil {
		return fmt.Errorf("stat destination dir: %w", statErr)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: destination %q is a symlink", ErrPathTraversal, absDest)
	}
	if !info.IsDir() {
		return fmt.Errorf("destination %s is not a directory", absDest)
	}

	entries, err := os.ReadDir(absDest)
	if err != nil {
		return fmt.Errorf("read destination dir: %w", err)
	}
	if len(entries) == 0 {
		if remErr := os.Remove(absDest); remErr == nil {
			if err := os.Rename(publishTmp, absDest); err != nil {
				return fmt.Errorf("publish destination dir: %w", err)
			}
			syncDir(filepath.Dir(absDest))
			cleanupTmp = false
			return nil
		}
	}

	// Non-empty destination (or unremovable mountpoint): validate no destination symlinks,
	// durably journal run-token-scoped stage/backup paths BEFORE writing anything into absDest,
	// unwind the ENTIRE journal on any failure, and clean up only journal-owned paths after commit.
	journalPath := PromotionJournalPath(absDest, manifest.LeaseID)
	journalTmp := journalPath + ".columbina_tmp"
	if err := validateDestinationNoSymlinks(absDest, ""); err != nil {
		return err
	}
	if err := validateDestinationNoSymlinks(absDest, PromotedMarker); err != nil {
		return err
	}
	if err := validateDestinationNoSymlinks(absDest, filepath.Base(journalPath)); err != nil {
		return err
	}
	for _, entry := range manifest.Entries {
		if err := validateDestinationNoSymlinks(absDest, entry.RelPath); err != nil {
			return err
		}
	}

	manifestByRel := make(map[string]types.ArtifactEntry, len(manifest.Entries))
	for _, entry := range manifest.Entries {
		manifestByRel[entry.RelPath] = entry
	}

	var journal promotionJournal
	if jfi, jErr := os.Lstat(journalPath); jErr == nil {
		if jfi.Mode()&os.ModeSymlink != 0 || !jfi.Mode().IsRegular() {
			return fmt.Errorf("existing promotion journal %q is not a regular file", journalPath)
		}
		raw, rErr := os.ReadFile(journalPath)
		if rErr != nil {
			return fmt.Errorf("read promotion journal: %w", rErr)
		}
		if uErr := json.Unmarshal(raw, &journal); uErr != nil {
			return fmt.Errorf("parse existing promotion journal: %w", uErr)
		}
		if err := normalizeLoadedJournal(&journal, manifest.JobID, manifest.LeaseID); err != nil {
			return fmt.Errorf("existing promotion journal %q: %w", journalPath, err)
		}
		for _, je := range journal.Entries {
			if err := validateDestinationNoSymlinks(absDest, je.RelPath); err != nil {
				return err
			}
			if err := validateDestinationNoSymlinks(absDest, je.StageRel); err != nil {
				return err
			}
			if je.BackupRel != "" {
				if err := validateDestinationNoSymlinks(absDest, je.BackupRel); err != nil {
					return err
				}
			}
		}
	} else if !os.IsNotExist(jErr) {
		return fmt.Errorf("stat promotion journal: %w", jErr)
	} else {
		runToken, err := newPromotionToken()
		if err != nil {
			return fmt.Errorf("generate promotion run token: %w", err)
		}
		journal = promotionJournal{
			JobID:    manifest.JobID,
			LeaseID:  manifest.LeaseID,
			RunToken: runToken,
			Entries:  make([]promotionJournalEntry, 0, len(manifest.Entries)),
		}
		for _, entry := range manifest.Entries {
			dst := filepath.Join(absDest, filepath.FromSlash(entry.RelPath))
			existed := false
			if fi, sErr := os.Lstat(dst); sErr == nil && !fi.IsDir() {
				existed = true
			} else if sErr != nil && !os.IsNotExist(sErr) {
				return fmt.Errorf("stat destination %q: %w", dst, sErr)
			}
			stageRel := entry.RelPath + fmt.Sprintf(".columbina_stage_%d_%s", manifest.LeaseID, runToken)
			if err := validateDestinationNoSymlinks(absDest, stageRel); err != nil {
				return err
			}
			if _, err := os.Lstat(filepath.Join(absDest, filepath.FromSlash(stageRel))); err == nil {
				return fmt.Errorf("promotion stage path %q already exists", stageRel)
			} else if !os.IsNotExist(err) {
				return err
			}
			if _, err := os.Lstat(filepath.Join(absDest, filepath.FromSlash(stageRel+".columbina_tmp"))); err == nil {
				return fmt.Errorf("promotion stage temp path %q already exists", stageRel+".columbina_tmp")
			} else if !os.IsNotExist(err) {
				return err
			}
			backupRel := ""
			if existed {
				backupRel = entry.RelPath + fmt.Sprintf(".columbina_bak_%d_%s", manifest.LeaseID, runToken)
				if err := validateDestinationNoSymlinks(absDest, backupRel); err != nil {
					return err
				}
				if _, err := os.Lstat(filepath.Join(absDest, filepath.FromSlash(backupRel))); err == nil {
					return fmt.Errorf("promotion backup path %q already exists", backupRel)
				} else if !os.IsNotExist(err) {
					return err
				}
			}
			journal.Entries = append(journal.Entries, promotionJournalEntry{
				RelPath:   entry.RelPath,
				Existed:   existed,
				StageRel:  stageRel,
				BackupRel: backupRel,
			})
		}
		jBytes, err := json.Marshal(journal)
		if err != nil {
			return fmt.Errorf("marshal promotion journal: %w", err)
		}
		if err := writeSyncAndRename(journalTmp, journalPath, jBytes); err != nil {
			return fmt.Errorf("write promotion journal: %w", err)
		}
	}

	type stagedMove struct {
		relPath string
		existed bool
		staged  string
		dst     string
		backup  string
	}
	moves := make([]stagedMove, 0, len(journal.Entries))
	cleanupStaged := func() {
		for _, mv := range moves {
			_ = os.Remove(mv.staged)
			_ = os.Remove(mv.staged + ".columbina_tmp")
		}
	}
	rollback := func() {
		cleanupStaged()
		_ = RestoreAbortedPromotion(absDest, manifest.LeaseID, manifest)
	}
	for _, je := range journal.Entries {
		if _, ok := manifestByRel[je.RelPath]; !ok {
			rollback()
			return fmt.Errorf("promotion journal entry %q missing from manifest", je.RelPath)
		}
		if err := validateDestinationNoSymlinks(absDest, je.RelPath); err != nil {
			rollback()
			return err
		}
		src := filepath.Join(publishTmp, filepath.FromSlash(je.RelPath))
		dst := filepath.Join(absDest, filepath.FromSlash(je.RelPath))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			rollback()
			return fmt.Errorf("create artifact parent dir: %w", err)
		}
		if err := validateDestinationNoSymlinks(absDest, je.RelPath); err != nil {
			rollback()
			return err
		}
		if err := validateDestinationNoSymlinks(absDest, je.StageRel); err != nil {
			rollback()
			return err
		}
		staged := filepath.Join(absDest, filepath.FromSlash(je.StageRel))
		if err := copyAndAtomicRename(src, staged); err != nil {
			rollback()
			return fmt.Errorf("stage %q into destination: %w", je.RelPath, err)
		}
		backup := ""
		if je.BackupRel != "" {
			if err := validateDestinationNoSymlinks(absDest, je.BackupRel); err != nil {
				rollback()
				return err
			}
			backup = filepath.Join(absDest, filepath.FromSlash(je.BackupRel))
		}
		moves = append(moves, stagedMove{
			relPath: je.RelPath,
			existed: je.Existed,
			staged:  staged,
			dst:     dst,
			backup:  backup,
		})
	}

	restoreFile := func(backup, dst string) {
		if err := os.Rename(backup, dst); err != nil {
			_ = os.Remove(dst)
			_ = os.Rename(backup, dst)
		}
	}
	touchedDirs := map[string]struct{}{absDest: {}}
	for _, mv := range moves {
		if err := validateDestinationNoSymlinks(absDest, mv.relPath); err != nil {
			rollback()
			return err
		}
		if stagePublishFailHook != nil {
			if err := stagePublishFailHook("before_entry", mv.relPath); err != nil {
				rollback()
				return err
			}
		}
		hadBackup := false
		if mv.existed && mv.backup != "" {
			if _, bErr := os.Lstat(mv.backup); bErr == nil {
				// Preserve this run token's backup created by an interrupted attempt of this lease.
				hadBackup = true
			} else if fi, sErr := os.Lstat(mv.dst); sErr == nil && !fi.IsDir() {
				if err := os.Rename(mv.dst, mv.backup); err != nil {
					rollback()
					return fmt.Errorf("backup existing %q: %w", mv.dst, err)
				}
				hadBackup = true
			}
		}
		if err := os.Rename(mv.staged, mv.dst); err != nil {
			if mv.existed {
				if fi, sErr := os.Lstat(mv.dst); sErr == nil && !fi.IsDir() && fi.Mode()&os.ModeSymlink == 0 {
					_ = os.Remove(mv.dst)
					if rErr := os.Rename(mv.staged, mv.dst); rErr != nil {
						if hadBackup {
							if _, dErr := os.Lstat(mv.dst); os.IsNotExist(dErr) {
								restoreFile(mv.backup, mv.dst)
							}
						}
						rollback()
						return fmt.Errorf("promote %q: %w", mv.dst, err)
					}
				} else {
					if hadBackup {
						if _, dErr := os.Lstat(mv.dst); os.IsNotExist(dErr) {
							restoreFile(mv.backup, mv.dst)
						}
					}
					rollback()
					return fmt.Errorf("promote %q: %w", mv.dst, err)
				}
			} else {
				rollback()
				return fmt.Errorf("promote %q: %w", mv.dst, err)
			}
		}
		touchedDirs[filepath.Dir(mv.dst)] = struct{}{}
		if stagePublishCrashHook != nil && stagePublishCrashHook("after_entry", mv.relPath) {
			// Simulate abrupt process death mid-loop (no rollback executed).
			return errors.New("simulated crash after entry")
		}
	}
	for d := range touchedDirs {
		syncDir(d)
	}
	if err := validateDestinationNoSymlinks(absDest, PromotedMarker); err != nil {
		rollback()
		return err
	}
	dstMarker := filepath.Join(absDest, PromotedMarker)
	if err := os.Rename(tmpMarker, dstMarker); err != nil {
		if cpErr := copyAndAtomicRename(tmpMarker, dstMarker); cpErr != nil {
			rollback()
			return fmt.Errorf("commit promoted marker: rename=%v fallback=%v", err, cpErr)
		}
	}
	syncDir(absDest)
	if stagePublishCrashHook != nil && stagePublishCrashHook("after_marker", "") {
		// Simulate abrupt process death after marker commit (before cleaning backups/journal).
		return errors.New("simulated crash after marker")
	}
	_ = CleanupCommittedPromotion(absDest, manifest.LeaseID, manifest)
	return nil
}

// CleanupCommittedPromotion removes temp dirs, journal-owned backups, and the pre-write journal
// once the promotion marker matches leaseID. It never deletes files not recorded in the verified
// journal, removes journalTmp before journalPath, and returns any error so callers retain retry state.
func CleanupCommittedPromotion(destDir string, leaseID int64, manifest *types.OutputManifest) error {
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}
	if err := validateDestinationNoSymlinks(absDest, ""); err != nil {
		return err
	}
	mJob, mLease, mErr := readPromotionMarkerStrict(absDest)
	if mErr != nil {
		if !os.IsNotExist(mErr) {
			return mErr
		}
		journalPath := PromotionJournalPath(absDest, leaseID)
		checkPaths := []string{
			PromotingTempDir(absDest, leaseID),
			journalPath,
			journalPath + ".columbina_tmp",
			filepath.Join(absDest, PromotedMarker+".columbina_tmp"),
		}
		for _, p := range checkPaths {
			if _, sErr := os.Lstat(p); sErr == nil {
				return fmt.Errorf("promotion marker missing in %q while cleanup artifact %q remains", absDest, p)
			} else if !os.IsNotExist(sErr) {
				return sErr
			}
		}
		return nil
	}
	if mLease != leaseID {
		return nil
	}
	var errs []error
	didDelete := false

	promTmp := PromotingTempDir(absDest, leaseID)
	if tfi, tErr := os.Lstat(promTmp); tErr == nil {
		if tfi.Mode()&os.ModeSymlink != 0 {
			errs = append(errs, fmt.Errorf("%w: promoting temp dir %q is a symlink", ErrPathTraversal, promTmp))
		} else if rErr := doRestoreRemoveAll(promTmp); rErr != nil && !os.IsNotExist(rErr) {
			errs = append(errs, rErr)
		} else if rErr == nil {
			didDelete = true
		}
	} else if !os.IsNotExist(tErr) {
		errs = append(errs, tErr)
	}

	markerTmpRel := PromotedMarker + ".columbina_tmp"
	if vErr := validateDestinationNoSymlinks(absDest, markerTmpRel); vErr == nil {
		if rErr := doRestoreRemove(filepath.Join(absDest, filepath.FromSlash(markerTmpRel))); rErr != nil && !os.IsNotExist(rErr) {
			errs = append(errs, rErr)
		} else if rErr == nil {
			didDelete = true
		}
	} else {
		errs = append(errs, vErr)
	}

	journalPath := PromotionJournalPath(absDest, leaseID)
	journalTmp := journalPath + ".columbina_tmp"
	journalTmpRel := filepath.Base(journalTmp)

	jfi, jErr := os.Lstat(journalPath)
	switch {
	case jErr == nil:
		if jfi.Mode()&os.ModeSymlink != 0 || !jfi.Mode().IsRegular() {
			errs = append(errs, fmt.Errorf("%w: journal %q is not a regular file", ErrPathTraversal, journalPath))
			break
		}
		raw, err := os.ReadFile(journalPath)
		if err != nil {
			errs = append(errs, err)
			break
		}
		var journal promotionJournal
		if err := json.Unmarshal(raw, &journal); err != nil {
			errs = append(errs, err)
			break
		}
		expectedJobID := mJob
		if manifest != nil && manifest.JobID != "" {
			expectedJobID = manifest.JobID
		}
		if err := normalizeLoadedJournal(&journal, expectedJobID, leaseID); err != nil {
			errs = append(errs, err)
			break
		}
		for _, je := range journal.Entries {
			if je.StageRel != "" {
				if vErr := validateDestinationNoSymlinks(absDest, je.StageRel); vErr == nil {
					stagePath := filepath.Join(absDest, filepath.FromSlash(je.StageRel))
					if rErr := doRestoreRemove(stagePath); rErr != nil && !os.IsNotExist(rErr) {
						errs = append(errs, rErr)
					} else if rErr == nil {
						didDelete = true
					}
				} else {
					errs = append(errs, vErr)
				}
				stageTmpRel := je.StageRel + ".columbina_tmp"
				if vErr := validateDestinationNoSymlinks(absDest, stageTmpRel); vErr == nil {
					if rErr := doRestoreRemove(filepath.Join(absDest, filepath.FromSlash(stageTmpRel))); rErr != nil && !os.IsNotExist(rErr) {
						errs = append(errs, rErr)
					} else if rErr == nil {
						didDelete = true
					}
				} else {
					errs = append(errs, vErr)
				}
			}
			if je.BackupRel != "" {
				if vErr := validateDestinationNoSymlinks(absDest, je.BackupRel); vErr == nil {
					if rErr := doRestoreRemove(filepath.Join(absDest, filepath.FromSlash(je.BackupRel))); rErr != nil && !os.IsNotExist(rErr) {
						errs = append(errs, rErr)
					} else if rErr == nil {
						didDelete = true
					}
				} else {
					errs = append(errs, vErr)
				}
			}
		}
		// Remove journalTmp BEFORE journalPath so a failure leaves journalPath intact for retry.
		if vErr := validateDestinationNoSymlinks(absDest, journalTmpRel); vErr == nil {
			if rErr := doRestoreRemove(journalTmp); rErr != nil && !os.IsNotExist(rErr) {
				errs = append(errs, rErr)
			} else if rErr == nil {
				didDelete = true
			}
		} else {
			errs = append(errs, vErr)
		}
		if len(errs) == 0 {
			if rErr := doRestoreRemove(journalPath); rErr != nil && !os.IsNotExist(rErr) {
				errs = append(errs, rErr)
			} else if rErr == nil {
				didDelete = true
			}
		}
	case os.IsNotExist(jErr):
		// Still clean any standalone journalTmp left behind when journalPath is already gone.
		if vErr := validateDestinationNoSymlinks(absDest, journalTmpRel); vErr == nil {
			if rErr := doRestoreRemove(journalTmp); rErr != nil && !os.IsNotExist(rErr) {
				errs = append(errs, rErr)
			} else if rErr == nil {
				didDelete = true
			}
		} else {
			errs = append(errs, vErr)
		}
	default:
		errs = append(errs, jErr)
	}

	if didDelete {
		syncDir(absDest)
	}
	return errors.Join(errs...)
}

// RestoreAbortedPromotion removes staging/temp files, restores journal-owned backups, and deletes
// newly created stranded files recorded in the pre-write journal. If any restore or unlink fails,
// it preserves the journal and returns an error so recovery can retry safely.
func RestoreAbortedPromotion(destDir string, leaseID int64, manifest *types.OutputManifest) error {
	if _, mLease, ok := ReadPromotionMarker(destDir); ok && mLease == leaseID {
		return nil
	}
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}
	if err := validateDestinationNoSymlinks(absDest, ""); err != nil {
		return err
	}
	promTmp := PromotingTempDir(absDest, leaseID)
	if tfi, tErr := os.Lstat(promTmp); tErr == nil {
		if tfi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: promoting temp dir %q is a symlink", ErrPathTraversal, promTmp)
		}
		_ = doRestoreRemoveAll(promTmp)
	} else if !os.IsNotExist(tErr) {
		return tErr
	}
	journalPath := PromotionJournalPath(absDest, leaseID)
	journalTmp := journalPath + ".columbina_tmp"

	jfi, jErr := os.Lstat(journalPath)
	if os.IsNotExist(jErr) {
		var errs []error
		if rErr := doRestoreRemove(journalTmp); rErr != nil && !os.IsNotExist(rErr) {
			errs = append(errs, rErr)
		}
		markerTmpRel := PromotedMarker + ".columbina_tmp"
		if err := validateDestinationNoSymlinks(absDest, markerTmpRel); err == nil {
			if rErr := doRestoreRemove(filepath.Join(absDest, filepath.FromSlash(markerTmpRel))); rErr != nil && !os.IsNotExist(rErr) {
				errs = append(errs, rErr)
			}
		}
		// Clean pre-journal legacy .columbina_stage_<leaseID> files left by v0.9.3/v0.9.4 crashes,
		// strictly only when size and SHA-256 exactly match the manifest entry.
		if manifest != nil {
			for _, entry := range manifest.Entries {
				legacyStageRel := entry.RelPath + fmt.Sprintf(".columbina_stage_%d", leaseID)
				if err := validateDestinationNoSymlinks(absDest, legacyStageRel); err != nil {
					continue
				}
				legacyStagePath := filepath.Join(absDest, filepath.FromSlash(legacyStageRel))
				fi, sErr := os.Lstat(legacyStagePath)
				if sErr != nil || !fi.Mode().IsRegular() || fi.Size() != entry.SizeBytes {
					continue
				}
				digest, size, hErr := FileSHA256(legacyStagePath)
				if hErr == nil && size == entry.SizeBytes && strings.EqualFold(digest, entry.SHA256) {
					if rErr := doRestoreRemove(legacyStagePath); rErr != nil && !os.IsNotExist(rErr) {
						errs = append(errs, fmt.Errorf("remove legacy stage %q: %w", legacyStagePath, rErr))
					}
				}
			}
			syncDir(absDest)
		}
		return errors.Join(errs...)
	}
	if jErr != nil {
		return fmt.Errorf("stat promotion journal: %w", jErr)
	}
	if jfi.Mode()&os.ModeSymlink != 0 || !jfi.Mode().IsRegular() {
		return fmt.Errorf("promotion journal %q is not a regular file", journalPath)
	}
	raw, rErr := os.ReadFile(journalPath)
	if rErr != nil {
		return fmt.Errorf("read promotion journal: %w", rErr)
	}
	var journal promotionJournal
	if uErr := json.Unmarshal(raw, &journal); uErr != nil {
		return fmt.Errorf("parse promotion journal: %w", uErr)
	}
	expectedJobID := ""
	if manifest != nil {
		expectedJobID = manifest.JobID
	}
	if err := normalizeLoadedJournal(&journal, expectedJobID, leaseID); err != nil {
		return fmt.Errorf("promotion journal %q: %w", journalPath, err)
	}

	var errs []error
	for i := len(journal.Entries) - 1; i >= 0; i-- {
		je := journal.Entries[i]
		if err := validateDestinationNoSymlinks(absDest, je.RelPath); err != nil {
			errs = append(errs, err)
			continue
		}
		if je.StageRel != "" {
			if err := validateDestinationNoSymlinks(absDest, je.StageRel); err != nil {
				errs = append(errs, err)
			} else {
				stagePath := filepath.Join(absDest, filepath.FromSlash(je.StageRel))
				if err := doRestoreRemove(stagePath); err != nil && !os.IsNotExist(err) {
					errs = append(errs, fmt.Errorf("remove stage %q: %w", stagePath, err))
				}
			}
			stageTmpRel := je.StageRel + ".columbina_tmp"
			if err := validateDestinationNoSymlinks(absDest, stageTmpRel); err != nil {
				errs = append(errs, err)
			} else {
				stageTmpPath := filepath.Join(absDest, filepath.FromSlash(stageTmpRel))
				if err := doRestoreRemove(stageTmpPath); err != nil && !os.IsNotExist(err) {
					errs = append(errs, fmt.Errorf("remove stage temp %q: %w", stageTmpPath, err))
				}
			}
		}
		dst := filepath.Join(absDest, filepath.FromSlash(je.RelPath))
		if je.Existed {
			if je.BackupRel == "" {
				errs = append(errs, fmt.Errorf("journal entry %q marked existed without backup_rel", je.RelPath))
				continue
			}
			if err := validateDestinationNoSymlinks(absDest, je.BackupRel); err != nil {
				errs = append(errs, err)
				continue
			}
			backupPath := filepath.Join(absDest, filepath.FromSlash(je.BackupRel))
			if _, bErr := os.Lstat(backupPath); bErr == nil {
				if err := doRestoreRename(backupPath, dst); err != nil {
					if rmErr := doRestoreRemove(dst); rmErr != nil && !os.IsNotExist(rmErr) {
						errs = append(errs, fmt.Errorf("restore backup %q -> %q: %w (remove dst: %v)", backupPath, dst, err, rmErr))
					} else if err2 := doRestoreRename(backupPath, dst); err2 != nil {
						errs = append(errs, fmt.Errorf("restore backup %q -> %q: %w", backupPath, dst, err2))
					}
				}
			} else if !os.IsNotExist(bErr) {
				errs = append(errs, fmt.Errorf("stat backup %q: %w", backupPath, bErr))
			}
		} else {
			if fi, sErr := os.Lstat(dst); sErr == nil && !fi.IsDir() && fi.Mode()&os.ModeSymlink == 0 {
				if err := doRestoreRemove(dst); err != nil && !os.IsNotExist(err) {
					errs = append(errs, fmt.Errorf("remove stranded output %q: %w", dst, err))
				}
			} else if sErr != nil && !os.IsNotExist(sErr) {
				errs = append(errs, fmt.Errorf("stat stranded output %q: %w", dst, sErr))
			}
		}
	}

	markerTmpRel := PromotedMarker + ".columbina_tmp"
	if err := validateDestinationNoSymlinks(absDest, markerTmpRel); err != nil {
		errs = append(errs, err)
	} else {
		if err := doRestoreRemove(filepath.Join(absDest, filepath.FromSlash(markerTmpRel))); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("remove marker temp %q: %w", markerTmpRel, err))
		}
	}
	if len(errs) == 0 {
		if err := doRestoreRemove(journalPath); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("remove promotion journal %q: %w", journalPath, err))
		}
		if err := doRestoreRemove(journalTmp); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("remove promotion journal temp %q: %w", journalTmp, err))
		}
	}
	syncDir(absDest)
	return errors.Join(errs...)
}

func syncDir(dir string) {
	f, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = f.Sync()
	_ = f.Close()
}

func writeSyncAndRename(tmp, dst string, data []byte) error {
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	syncDir(filepath.Dir(dst))
	return nil
}

func copyAndAtomicRename(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".columbina_tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// FileSHA256 computes the lowercase hex SHA-256 digest and byte size of a file.
func FileSHA256(path string) (string, int64, error) {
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
