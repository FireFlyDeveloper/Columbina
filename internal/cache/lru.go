package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const indexFilename = "index.json"

// ErrExceedsQuota is returned when a single cached item exceeds the total configured disk quota.
var ErrExceedsQuota = errors.New("item size exceeds LRU cache quota")

type entry struct {
	Key        string    `json:"key"`
	RelPath    string    `json:"rel_path"`
	SizeBytes  int64     `json:"size_bytes"`
	LastAccess time.Time `json:"last_access"`
}

type indexFile struct {
	Entries map[string]*entry `json:"entries"`
}

// LRUCache manages local AI models or scratch artifacts under a hard disk quota with LRU eviction.
type LRUCache struct {
	mu         sync.Mutex
	dir        string
	quotaBytes int64
	entries    map[string]*entry
	nowFn      func() time.Time
}

// NewLRUCache opens or initializes an LRU disk cache in dir bounded by quotaBytes.
func NewLRUCache(dir string, quotaBytes int64) (*LRUCache, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create cache dir: %w", err)
	}
	if quotaBytes <= 0 {
		quotaBytes = 1024 * 1024 * 1024 // 1 GiB safe default
	}
	c := &LRUCache{
		dir:        dir,
		quotaBytes: quotaBytes,
		entries:    make(map[string]*entry),
		nowFn:      func() time.Time { return time.Now().UTC() },
	}
	if err := c.loadAndReconcile(); err != nil {
		return nil, err
	}
	return c, nil
}

// SetQuotaBytes updates the hard quota and immediately evicts LRU items if usage exceeds it.
func (c *LRUCache) SetQuotaBytes(quotaBytes int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if quotaBytes <= 0 {
		return errors.New("quota must be positive")
	}
	c.quotaBytes = quotaBytes
	c.evictIfNeededLocked(0)
	return c.saveLocked()
}

// Get returns the local file path for key if cached and present on disk, refreshing its LRU timestamp.
func (c *LRUCache) Get(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.entries[key]
	if !ok {
		return "", false
	}
	full := filepath.Join(c.dir, ent.RelPath)
	st, err := os.Stat(full)
	if err != nil || st.IsDir() {
		delete(c.entries, key)
		_ = c.saveLocked()
		return "", false
	}
	ent.LastAccess = c.nowFn()
	ent.SizeBytes = st.Size()
	_ = c.saveLocked()
	return full, true
}

// Put copies srcPath into the cache under key, evicting least-recently-used entries to stay within quota.
func (c *LRUCache) Put(key, srcPath string) (string, error) {
	st, err := os.Stat(srcPath)
	if err != nil {
		return "", fmt.Errorf("stat cache source: %w", err)
	}
	if st.IsDir() {
		return "", errors.New("cache Put supports regular files only")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if st.Size() > c.quotaBytes {
		return "", fmt.Errorf("%w: %d > %d", ErrExceedsQuota, st.Size(), c.quotaBytes)
	}
	if existing, ok := c.entries[key]; ok {
		_ = os.Remove(filepath.Join(c.dir, existing.RelPath))
		delete(c.entries, key)
	}
	c.evictIfNeededLocked(st.Size())

	rel := keyToFilename(key)
	dst := filepath.Join(c.dir, rel)
	tmp := dst + ".tmp"
	in, err := os.Open(srcPath)
	if err != nil {
		return "", err
	}
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		in.Close()
		return "", err
	}
	written, copyErr := io.Copy(out, in)
	in.Close()
	closeErr := out.Close()
	if copyErr != nil || closeErr != nil {
		_ = os.Remove(tmp)
		if copyErr != nil {
			return "", copyErr
		}
		return "", closeErr
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	c.entries[key] = &entry{
		Key:        key,
		RelPath:    rel,
		SizeBytes:  written,
		LastAccess: c.nowFn(),
	}
	if err := c.saveLocked(); err != nil {
		return "", err
	}
	return dst, nil
}

// PutBytes stores raw bytes in the cache under key with LRU eviction enforcement.
func (c *LRUCache) PutBytes(key string, data []byte) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	size := int64(len(data))
	if size > c.quotaBytes {
		return "", fmt.Errorf("%w: %d > %d", ErrExceedsQuota, size, c.quotaBytes)
	}
	if existing, ok := c.entries[key]; ok {
		_ = os.Remove(filepath.Join(c.dir, existing.RelPath))
		delete(c.entries, key)
	}
	c.evictIfNeededLocked(size)
	rel := keyToFilename(key)
	dst := filepath.Join(c.dir, rel)
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	c.entries[key] = &entry{
		Key:        key,
		RelPath:    rel,
		SizeBytes:  size,
		LastAccess: c.nowFn(),
	}
	if err := c.saveLocked(); err != nil {
		return "", err
	}
	return dst, nil
}

// ListKeys returns cached keys sorted lexicographically.
func (c *LRUCache) ListKeys() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([]string, 0, len(c.entries))
	for k := range c.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// UsageBytes returns total bytes currently tracked in the cache.
func (c *LRUCache) UsageBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.usageLocked()
}

func (c *LRUCache) usageLocked() int64 {
	var total int64
	for _, ent := range c.entries {
		total += ent.SizeBytes
	}
	return total
}

func (c *LRUCache) evictIfNeededLocked(incomingBytes int64) {
	if c.usageLocked()+incomingBytes <= c.quotaBytes {
		return
	}
	list := make([]*entry, 0, len(c.entries))
	for _, ent := range c.entries {
		list = append(list, ent)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].LastAccess.Equal(list[j].LastAccess) {
			return list[i].Key < list[j].Key
		}
		return list[i].LastAccess.Before(list[j].LastAccess)
	})
	for _, ent := range list {
		if c.usageLocked()+incomingBytes <= c.quotaBytes {
			break
		}
		_ = os.RemoveAll(filepath.Join(c.dir, ent.RelPath))
		delete(c.entries, ent.Key)
	}
}

func (c *LRUCache) loadAndReconcile() error {
	idxPath := filepath.Join(c.dir, indexFilename)
	data, err := os.ReadFile(idxPath)
	if err == nil {
		var idx indexFile
		if jErr := json.Unmarshal(data, &idx); jErr == nil && idx.Entries != nil {
			for k, ent := range idx.Entries {
				full := filepath.Join(c.dir, ent.RelPath)
				if st, sErr := os.Stat(full); sErr == nil && !st.IsDir() {
					ent.SizeBytes = st.Size()
					c.entries[k] = ent
				}
			}
		}
	}
	c.evictIfNeededLocked(0)
	return c.saveLocked()
}

func (c *LRUCache) saveLocked() error {
	idx := indexFile{Entries: c.entries}
	data, err := json.MarshalIndent(idx, "", "  ")
	if err != nil {
		return err
	}
	idxPath := filepath.Join(c.dir, indexFilename)
	tmp := idxPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, idxPath)
}

func keyToFilename(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:16]) + ".bin"
}
