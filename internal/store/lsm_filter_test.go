package store

import (
	"fmt"
	"hash/maphash"
	"os"
	"testing"

	"reservoir/internal/lsmengine"
)

// TestKeyFilterNoFalseNegatives: every added key is found, through growth, and
// the false-positive rate stays low.
func TestKeyFilterNoFalseNegatives(t *testing.T) {
	seed := maphash.MakeSeed()
	var f keyFilter
	const n = 200000
	for i := 0; i < n; i++ {
		f.add(maphash.String(seed, fmt.Sprintf("key:%d", i)))
		if i%997 == 0 { // adding again must not consume capacity
			f.add(maphash.String(seed, fmt.Sprintf("key:%d", i)))
		}
	}
	for i := 0; i < n; i++ {
		if !f.has(maphash.String(seed, fmt.Sprintf("key:%d", i))) {
			t.Fatalf("key %d lost", i)
		}
	}
	fp := 0
	for i := 0; i < n; i++ {
		if f.has(maphash.String(seed, fmt.Sprintf("other:%d", i))) {
			fp++
		}
	}
	if rate := float64(fp) / n; rate > 0.06 {
		t.Fatalf("false-positive rate %.3f", rate)
	}
	if perKey := float64(f.bytes()*8) / n; perKey > 2*filterBitsPerKey+1 {
		t.Fatalf("%.1f bits per key", perKey)
	}
}

// TestLSMFilterSkipsReadsForNewKeys: writes of new keys do not read the engine,
// existing keys are still found after eviction, restart and FLUSHALL.
func TestLSMFilterSkipsReadsForNewKeys(t *testing.T) {
	dir, err := os.MkdirTemp("", "reservoir-filter-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	open := func() *LockFreeStore {
		s := NewLockFreeStore(&Limits{MaxMemoryUsage: 1 << 20, MaxKeySize: 1 << 20, MaxValueSize: 1 << 20})
		if err := s.EnableLSM(dir, lsmengine.Options{CacheBytes: 1 << 20}); err != nil {
			t.Fatal(err)
		}
		return s
	}
	skips := func(s *LockFreeStore) int64 { return s.LSMStats()["key_filter_skips"].(int64) }

	s := open()
	const n = 20000
	for i := 0; i < n; i++ {
		s.Set(fmt.Sprintf("key:%d", i), "value-0123456789")
	}
	if got := skips(s); got < n*95/100 {
		t.Fatalf("only %d of %d new-key writes skipped the engine read", got, n)
	}
	if _, ev, _ := s.LSMCacheStats(); ev == 0 {
		t.Fatal("test needs eviction")
	}
	check := func(s *LockFreeStore, when string) {
		t.Helper()
		for i := 0; i < n; i++ {
			if v, ok, _ := s.GetString(fmt.Sprintf("key:%d", i)); !ok || v != "value-0123456789" {
				t.Fatalf("%s: key %d = %q, %v", when, i, v, ok)
			}
		}
		if got := s.GetKeyCount(); got != n {
			t.Fatalf("%s: %d keys, want %d", when, got, n)
		}
	}
	check(s, "after eviction")
	// Overwrites of evicted keys must find the old record (key count stays).
	for i := 0; i < n; i += 7 {
		s.Set(fmt.Sprintf("key:%d", i), "value-0123456789")
	}
	check(s, "after overwrites")
	s.Stop()

	s = open()
	check(s, "after restart")
	s.Clear()
	if got := s.GetKeyCount(); got != 0 {
		t.Fatalf("%d keys after clear", got)
	}
	if _, ok, _ := s.GetString("key:1"); ok {
		t.Fatal("key survived clear")
	}
	s.Set("key:1", "again")
	if v, _, _ := s.GetString("key:1"); v != "again" {
		t.Fatalf("after clear: %q", v)
	}
	s.Stop()
	s = open()
	defer s.Stop()
	if got := s.GetKeyCount(); got != 1 {
		t.Fatalf("%d keys after clear and restart, want 1", got)
	}
}
