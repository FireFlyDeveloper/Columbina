package cache

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLRUCacheEvictionAndQuota(t *testing.T) {
	dir := t.TempDir()
	c, err := NewLRUCache(dir, 100)
	if err != nil {
		t.Fatalf("NewLRUCache: %v", err)
	}
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	c.nowFn = func() time.Time {
		now = now.Add(time.Second)
		return now
	}

	if _, err := c.PutBytes("m1", make([]byte, 40)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutBytes("m2", make([]byte, 40)); err != nil {
		t.Fatal(err)
	}
	// Access m1 so m2 becomes least recently used.
	if _, ok := c.Get("m1"); !ok {
		t.Fatal("expected m1 cached")
	}
	// Inserting m3 (40 bytes) should evict m2, leaving m1 + m3 (80 bytes).
	if _, err := c.PutBytes("m3", make([]byte, 40)); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Get("m2"); ok {
		t.Fatal("expected m2 evicted")
	}
	if _, ok := c.Get("m1"); !ok {
		t.Fatal("expected m1 retained")
	}
	if _, ok := c.Get("m3"); !ok {
		t.Fatal("expected m3 retained")
	}
	if got := c.UsageBytes(); got != 80 {
		t.Fatalf("usage=%d want=80", got)
	}

	// Single item exceeding quota must fail cleanly.
	if _, err := c.PutBytes("huge", make([]byte, 120)); !errors.Is(err, ErrExceedsQuota) {
		t.Fatalf("expected ErrExceedsQuota, got %v", err)
	}

	// Test Put from file and reload persistence.
	src := filepath.Join(t.TempDir(), "model.bin")
	if err := os.WriteFile(src, make([]byte, 30), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Put("m4", src); err != nil {
		t.Fatalf("Put: %v", err)
	}
	c2, err := NewLRUCache(dir, 100)
	if err != nil {
		t.Fatalf("reload cache: %v", err)
	}
	if c2.UsageBytes() > 100 {
		t.Fatalf("usage exceeded quota after reload: %d", c2.UsageBytes())
	}
}
