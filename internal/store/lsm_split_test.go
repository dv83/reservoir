package store

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"reservoir/internal/lsmengine"
)

func openSplitStore(t *testing.T, dir string, budget int64) *LockFreeStore {
	t.Helper()
	s := NewLockFreeStore(&Limits{MaxKeySize: 1024, MaxValueSize: 1 << 20, MaxMemoryUsage: budget})
	if err := s.EnableLSM(dir, lsmengine.Options{CacheBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	return s
}

// elemRecords counts the element records stored for key.
func elemRecords(t *testing.T, s *LockFreeStore, key string) int {
	t.Helper()
	sh := s.getShard(key)
	n := 0
	if err := s.engine.ScanPrefix(elemPrefix(sh.idx, key), func(_, _ []byte) bool { n++; return true }); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestLSMLargeContainersUsePerElementRecords (add-lsm-storage, task 5.3): a
// large set and hash are stored as element records, survive eviction and a
// restart exactly, and their records go away with the key.
func TestLSMLargeContainersUsePerElementRecords(t *testing.T) {
	for _, cluster := range []bool{false, true} {
		t.Run(fmt.Sprintf("cluster=%v", cluster), func(t *testing.T) {
			dir := t.TempDir()
			s := openSplitStore(t, dir, 1<<30)
			if cluster {
				s.SetLocalOrigin(7)
			}
			const n = 1000
			ts := int64(1000)
			for i := 0; i < n; i++ {
				m := fmt.Sprintf("m%04d", i)
				if cluster {
					ts++
					s.SAddLWW("set", ts, 0, 1, m)
					s.HSetLWW("hash", ts, 0, 1, m, "v"+m)
				} else {
					s.SAdd("set", m)
					s.HSet("hash", m, "v"+m)
				}
			}
			s.SAdd("small", "a", "b")
			// Remove some, overwrite some.
			for i := 0; i < n; i += 10 {
				m := fmt.Sprintf("m%04d", i)
				if cluster {
					ts++
					s.SRemLWW("set", ts, 0, 1, m)
					s.HDelLWW("hash", ts, 0, 1, m)
				} else {
					s.SRem("set", m)
					s.HDel("hash", m)
				}
			}
			s.HSet("hash", "m0001", "changed")

			if got := elemRecords(t, s, "small"); got != 0 {
				t.Fatalf("small set has %d element records", got)
			}
			wantRecords := n - n/10 // plain: removed elements leave nothing
			if cluster {
				wantRecords = n // tombstoned elements keep their stamps
			}
			if got := elemRecords(t, s, "set"); got != wantRecords {
				t.Fatalf("set has %d element records, want %d", got, wantRecords)
			}
			if got := elemRecords(t, s, "hash"); got != wantRecords {
				t.Fatalf("hash has %d element records, want %d", got, wantRecords)
			}

			snapshot := func(s *LockFreeStore) (map[string]interface{}, map[string]interface{}) {
				set := s.getShard("set")
				set.mu.Lock()
				a := normalize(set.getV("set"))
				set.mu.Unlock()
				hash := s.getShard("hash")
				hash.mu.Lock()
				b := normalize(hash.getV("hash"))
				hash.mu.Unlock()
				return a, b
			}
			check := func(s *LockFreeStore, when string, wantSet, wantHash map[string]interface{}) {
				t.Helper()
				gotSet, gotHash := snapshot(s)
				if fmt.Sprint(gotSet) != fmt.Sprint(wantSet) {
					t.Fatalf("%s: set differs", when)
				}
				if fmt.Sprint(gotHash) != fmt.Sprint(wantHash) {
					t.Fatalf("%s: hash differs", when)
				}
				if c, _ := s.SCard("set"); c != n-n/10 {
					t.Fatalf("%s: SCARD %d", when, c)
				}
				if v, ok, _ := s.HGet("hash", "m0001"); !ok || v != "changed" {
					t.Fatalf("%s: HGET %q %v", when, v, ok)
				}
				if l, _ := s.HLen("hash"); l != n-n/10 {
					t.Fatalf("%s: HLEN %d", when, l)
				}
			}
			wantSet, wantHash := snapshot(s)
			evictAll(s)
			check(s, "after eviction", wantSet, wantHash)
			// A write after a reload is incremental and still exact (the
			// snapshots include each value's accounted memory).
			evictAll(s)
			s.SAdd("set", "late")
			s.SRem("set", "late")
			check(s, "after reload and write", wantSet, wantHash)
			s.Stop()

			s = openSplitStore(t, dir, 1<<30)
			defer s.Stop()
			if cluster {
				s.SetLocalOrigin(7)
			}
			check(s, "after restart", wantSet, wantHash)
			members, _ := s.SMembers("set")
			sort.Strings(members)
			if len(members) != n-n/10 || members[0] != "m0001" {
				t.Fatalf("SMEMBERS after restart: %d members, first %q", len(members), members[0])
			}

			// Deleting, replacing and expiring the keys removes the records.
			s.Delete("set")
			if got := elemRecords(t, s, "set"); got != 0 {
				t.Fatalf("%d element records left after DEL", got)
			}
			s.SAdd("set", "x") // a new, small set under the same key
			if got := elemRecords(t, s, "set"); got != 0 {
				t.Fatalf("%d element records for the new small set", got)
			}
			if c, _ := s.SCard("set"); c != 1 {
				t.Fatalf("SCARD of the new set = %d", c)
			}
			s.SetExpiry("hash", time.Now().Add(30*time.Millisecond))
			evictAll(s)
			time.Sleep(60 * time.Millisecond)
			if _, ok, _ := s.HGet("hash", "m0001"); ok {
				t.Fatal("expired hash still readable")
			}
			// The first read finds the deadline on disk; the next access (or the
			// reaper) reclaims the key and its element records.
			s.HGet("hash", "m0001")
			if got := elemRecords(t, s, "hash"); got != 0 {
				t.Fatalf("%d element records left after expiry", got)
			}
		})
	}
}

// TestLSMLargeContainerWriteCost: a write to a large set or hash costs about
// what a write to a small one does (it used to re-encode the whole container).
func TestLSMLargeContainerWriteCost(t *testing.T) {
	s := openSplitStore(t, t.TempDir(), 1<<30)
	defer s.Stop()
	timeAdds := func(key string, from int) time.Duration {
		start := time.Now()
		for i := from; i < from+2000; i++ {
			s.SAdd(key, fmt.Sprintf("member-%d", i))
			s.HSet(key+"h", fmt.Sprintf("field-%d", i), "v")
		}
		return time.Since(start)
	}
	for i := 0; i < 100; i++ {
		s.SAdd("small", fmt.Sprintf("member-%d", i))
		s.HSet("smallh", fmt.Sprintf("field-%d", i), "v")
	}
	small := timeAdds("small", 100)
	for i := 0; i < 200000; i += 1000 {
		batch := make([]string, 0, 1000)
		pairs := make([]string, 0, 2000)
		for j := 0; j < 1000; j++ {
			batch = append(batch, fmt.Sprintf("member-%d", i+j))
			pairs = append(pairs, fmt.Sprintf("field-%d", i+j), "v")
		}
		s.SAdd("large", batch...)
		s.HSet("largeh", pairs...)
	}
	large := timeAdds("large", 200000)
	t.Logf("2000 SADD+HSET: small containers %v, 200K-element containers %v", small, large)
	if large > 10*small+50*time.Millisecond {
		t.Fatalf("writes to 200K-element containers took %v, to small ones %v", large, small)
	}
}
