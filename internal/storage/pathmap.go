package storage

import (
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

// CheckDestinationPromotable verifies destDir has not already been promoted for a different job or lease.
func CheckDestinationPromotable(destDir, jobID string, leaseID int64) error {
	markerPath := filepath.Join(destDir, PromotedMarker)
	if _, err := os.Stat(markerPath); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	mJob, mLease, ok := ReadPromotionMarker(destDir)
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
	RelPath string `json:"rel_path"`
	Existed bool   `json:"existed"`
}

type promotionJournal struct {
	JobID   string                  `json:"job_id"`
	LeaseID int64                   `json:"lease_id"`
	Entries []promotionJournalEntry `json:"entries"`
}

var stagePublishCrashHook func(stage string, relPath string) bool
var stagePublishFailHook func(stage string, relPath string) error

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
	info, statErr := os.Stat(absDest)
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

	// Non-empty destination (or unremovable mountpoint): stage all entries beside their final names,
	// durably journal each entry's pre-existing state, back up pre-existing files before replacing
	// them, unwind the ENTIRE journal on any failure (including prior crashed attempts), and clean
	// up backups and the journal only after committing the promotion marker.
	type stagedMove struct {
		relPath string
		staged  string
		dst     string
		backup  string
	}
	moves := make([]stagedMove, 0, len(manifest.Entries))
	cleanupStaged := func() {
		for _, mv := range moves {
			_ = os.Remove(mv.staged)
		}
	}
	for _, entry := range manifest.Entries {
		src := filepath.Join(publishTmp, filepath.FromSlash(entry.RelPath))
		dst := filepath.Join(absDest, filepath.FromSlash(entry.RelPath))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			cleanupStaged()
			return fmt.Errorf("create artifact parent dir: %w", err)
		}
		staged := dst + fmt.Sprintf(".columbina_stage_%d", manifest.LeaseID)
		if err := copyAndAtomicRename(src, staged); err != nil {
			cleanupStaged()
			return fmt.Errorf("stage %q into destination: %w", entry.RelPath, err)
		}
		backup := dst + fmt.Sprintf(".columbina_bak_%d", manifest.LeaseID)
		moves = append(moves, stagedMove{relPath: entry.RelPath, staged: staged, dst: dst, backup: backup})
	}

	journalPath := PromotionJournalPath(absDest, manifest.LeaseID)
	journalTmp := journalPath + ".columbina_tmp"
	var journal promotionJournal
	if raw, rErr := os.ReadFile(journalPath); rErr == nil {
		if uErr := json.Unmarshal(raw, &journal); uErr != nil {
			cleanupStaged()
			return fmt.Errorf("parse existing promotion journal: %w", uErr)
		}
	} else if !os.IsNotExist(rErr) {
		cleanupStaged()
		return fmt.Errorf("read promotion journal: %w", rErr)
	} else {
		journal = promotionJournal{
			JobID:   manifest.JobID,
			LeaseID: manifest.LeaseID,
			Entries: make([]promotionJournalEntry, 0, len(moves)),
		}
		for _, mv := range moves {
			existed := false
			if _, bErr := os.Lstat(mv.backup); bErr == nil {
				existed = true
			} else if fi, sErr := os.Lstat(mv.dst); sErr == nil && !fi.IsDir() {
				existed = true
			}
			journal.Entries = append(journal.Entries, promotionJournalEntry{
				RelPath: mv.relPath,
				Existed: existed,
			})
		}
		jBytes, err := json.Marshal(journal)
		if err != nil {
			cleanupStaged()
			return fmt.Errorf("marshal promotion journal: %w", err)
		}
		if err := writeSyncAndRename(journalTmp, journalPath, jBytes); err != nil {
			cleanupStaged()
			return fmt.Errorf("write promotion journal: %w", err)
		}
	}
	existedByRel := make(map[string]bool, len(journal.Entries))
	for _, je := range journal.Entries {
		existedByRel[je.RelPath] = je.Existed
	}

	rollback := func() {
		cleanupStaged()
		RestoreAbortedPromotion(absDest, manifest.LeaseID, manifest)
	}
	restoreFile := func(backup, dst string) {
		if err := os.Rename(backup, dst); err != nil {
			_ = os.Remove(dst)
			_ = os.Rename(backup, dst)
		}
	}
	touchedDirs := map[string]struct{}{absDest: {}}
	for _, mv := range moves {
		if stagePublishFailHook != nil {
			if err := stagePublishFailHook("before_entry", mv.relPath); err != nil {
				rollback()
				return err
			}
		}
		existed := existedByRel[mv.relPath]
		hadBackup := false
		if existed {
			if _, bErr := os.Lstat(mv.backup); bErr == nil {
				// Preserve an existing lease-scoped backup from an interrupted attempt of this same lease.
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
			if existed {
				if fi, sErr := os.Lstat(mv.dst); sErr == nil && !fi.IsDir() {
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
	CleanupCommittedPromotion(absDest, manifest.LeaseID, manifest)
	return nil
}

// CleanupCommittedPromotion removes temp dirs, backups, and the pre-write journal once the
// promotion marker matches leaseID. It is a no-op if the marker is missing or belongs to another lease.
func CleanupCommittedPromotion(destDir string, leaseID int64, manifest *types.OutputManifest) {
	if _, mLease, ok := ReadPromotionMarker(destDir); !ok || mLease != leaseID {
		return
	}
	_ = os.RemoveAll(PromotingTempDir(destDir, leaseID))
	journalPath := PromotionJournalPath(destDir, leaseID)
	_ = os.Remove(journalPath)
	_ = os.Remove(journalPath + ".columbina_tmp")
	if manifest == nil {
		if absDest, err := filepath.Abs(destDir); err == nil {
			syncDir(absDest)
		}
		return
	}
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return
	}
	for _, entry := range manifest.Entries {
		dst := filepath.Join(absDest, filepath.FromSlash(entry.RelPath))
		_ = os.Remove(dst + fmt.Sprintf(".columbina_stage_%d", leaseID))
		_ = os.Remove(dst + fmt.Sprintf(".columbina_bak_%d", leaseID))
	}
	syncDir(absDest)
}

// RestoreAbortedPromotion removes staging/temp files, restores any lease-scoped backups, and
// deletes newly created stranded files recorded in the pre-write journal. It is a no-op if the
// promotion marker already matches leaseID.
func RestoreAbortedPromotion(destDir string, leaseID int64, manifest *types.OutputManifest) {
	if _, mLease, ok := ReadPromotionMarker(destDir); ok && mLease == leaseID {
		return
	}
	_ = os.RemoveAll(PromotingTempDir(destDir, leaseID))
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return
	}
	restoreFile := func(backup, dst string) {
		if rErr := os.Rename(backup, dst); rErr != nil {
			_ = os.Remove(dst)
			_ = os.Rename(backup, dst)
		}
	}
	journalPath := PromotionJournalPath(absDest, leaseID)
	if raw, rErr := os.ReadFile(journalPath); rErr == nil {
		var journal promotionJournal
		if json.Unmarshal(raw, &journal) == nil {
			for i := len(journal.Entries) - 1; i >= 0; i-- {
				je := journal.Entries[i]
				dst := filepath.Join(absDest, filepath.FromSlash(je.RelPath))
				_ = os.Remove(dst + fmt.Sprintf(".columbina_stage_%d", leaseID))
				backup := dst + fmt.Sprintf(".columbina_bak_%d", leaseID)
				if je.Existed {
					if _, bErr := os.Lstat(backup); bErr == nil {
						restoreFile(backup, dst)
					}
				} else {
					if fi, sErr := os.Lstat(dst); sErr == nil && !fi.IsDir() {
						_ = os.Remove(dst)
					}
				}
			}
		}
	}
	if manifest != nil {
		for _, entry := range manifest.Entries {
			dst := filepath.Join(absDest, filepath.FromSlash(entry.RelPath))
			_ = os.Remove(dst + fmt.Sprintf(".columbina_stage_%d", leaseID))
			backup := dst + fmt.Sprintf(".columbina_bak_%d", leaseID)
			if _, err := os.Lstat(backup); err == nil {
				restoreFile(backup, dst)
			}
		}
	}
	_ = os.Remove(journalPath)
	_ = os.Remove(journalPath + ".columbina_tmp")
	syncDir(absDest)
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
