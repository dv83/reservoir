package store

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
)

func liveHeap() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// TestAccountedMemoryTracksHeap (fix-memory-accounting): for every data type,
// standalone and cluster, accounted memory stays within [0.75, 1.35] of the Go
// heap the data occupies. The overhead constants in memory_size.go are
// calibrated against this test; if a Go release changes map or allocator
// layout enough to fail it, re-measure them.
func TestAccountedMemoryTracksHeap(t *testing.T) {
	if lsmTestDir != "" {
		t.Skip("memory-mode accounting")
	}
	type workload struct {
		name string
		fill func(s *LockFreeStore, cluster bool)
	}
	ts := int64(1000)
	workloads := []workload{
		{"strings: 300K x 16B key, 16B value", func(s *LockFreeStore, _ bool) {
			for i := 0; i < 300000; i++ {
				s.Set(fmt.Sprintf("key:%012d", i), fmt.Sprintf("val:%012d", i))
			}
		}},
		{"strings: 200K x 40B key, 100B value", func(s *LockFreeStore, _ bool) {
			v := strings.Repeat("x", 90)
			for i := 0; i < 200000; i++ {
				s.Set(fmt.Sprintf("user:session:profile:%020d", i), v+fmt.Sprintf("%010d", i))
			}
		}},
		{"strings: 60K x 16B key, 1KB value", func(s *LockFreeStore, _ bool) {
			v := strings.Repeat("x", 1024)
			for i := 0; i < 60000; i++ {
				s.Set(fmt.Sprintf("key:%012d", i), v+fmt.Sprint(i))
			}
		}},
		{"strings: 2K x 16B key, 40KB value", func(s *LockFreeStore, _ bool) {
			v := strings.Repeat("x", 40000)
			for i := 0; i < 2000; i++ {
				s.Set(fmt.Sprintf("key:%012d", i), v+fmt.Sprint(i))
			}
		}},
		{"counters: 200K", func(s *LockFreeStore, _ bool) {
			for i := 0; i < 200000; i++ {
				s.IncrBy(fmt.Sprintf("ctr:%012d", i), 5)
			}
		}},
		{"set: 1 x 300K members", func(s *LockFreeStore, cluster bool) {
			for i := 0; i < 300000; i++ {
				m := fmt.Sprintf("mem:%012d", i)
				if cluster {
					ts++
					s.SAddLWW("set", ts, 0, 7, m)
				} else {
					s.SAdd("set", m)
				}
			}
		}},
		{"sets: 40K x 10 members", func(s *LockFreeStore, cluster bool) {
			for i := 0; i < 40000; i++ {
				for j := 0; j < 10; j++ {
					k, m := fmt.Sprintf("set:%012d", i), fmt.Sprintf("mem:%012d", j)
					if cluster {
						ts++
						s.SAddLWW(k, ts, 0, 7, m)
					} else {
						s.SAdd(k, m)
					}
				}
			}
		}},
		{"hash: 1 x 200K fields", func(s *LockFreeStore, cluster bool) {
			for i := 0; i < 200000; i++ {
				f, v := fmt.Sprintf("fld:%012d", i), fmt.Sprintf("value-%010d", i)
				if cluster {
					ts++
					s.HSetLWW("hash", ts, 0, 7, f, v)
				} else {
					s.HSet("hash", f, v)
				}
			}
		}},
		{"hashes: 40K x 10 fields", func(s *LockFreeStore, cluster bool) {
			for i := 0; i < 40000; i++ {
				for j := 0; j < 10; j++ {
					k, f, v := fmt.Sprintf("h:%014d", i), fmt.Sprintf("fld:%012d", j), fmt.Sprintf("value-%010d", i)
					if cluster {
						ts++
						s.HSetLWW(k, ts, 0, 7, f, v)
					} else {
						s.HSet(k, f, v)
					}
				}
			}
		}},
		{"lists: 40K x 10 elements", func(s *LockFreeStore, _ bool) {
			for i := 0; i < 40000; i++ {
				k := fmt.Sprintf("l:%014d", i)
				for j := 0; j < 10; j++ {
					s.RPush(k, fmt.Sprintf("value-%010d", i))
				}
				s.DrainListDelta(k) // replication drains pending deltas
			}
		}},
		{"list: 1 x 200K elements (20K in cluster)", func(s *LockFreeStore, cluster bool) {
			// A CRDT list rebuilds its read view on every push, so the cluster
			// case stays small; padding keys keep the store's own fixed heap
			// from dominating it.
			n := 200000
			if cluster {
				n = 20000
				for i := 0; i < 20000; i++ {
					s.Set(fmt.Sprintf("pad:%012d", i), "x")
				}
			}
			for i := 0; i < n; i += 1000 {
				batch := make([]string, 1000)
				for j := range batch {
					batch[j] = fmt.Sprintf("value-%010d", i+j)
				}
				s.RPush("l", batch...)
				s.DrainListDelta("l")
			}
		}},
	}
	for _, cluster := range []bool{false, true} {
		for _, w := range workloads {
			before := liveHeap()
			s := NewLockFreeStore(&Limits{MaxKeySize: 1024, MaxValueSize: 1 << 30, MaxMemoryUsage: 1 << 40})
			if cluster {
				s.SetLocalOrigin(7)
			}
			w.fill(s, cluster)
			real := liveHeap() - before
			accounted := s.GetMemoryUsage()
			ratio := float64(accounted) / float64(real)
			t.Logf("cluster=%-5v %-36s accounted %6.1f MB, heap %6.1f MB, ratio %.2f", cluster, w.name, float64(accounted)/1e6, float64(real)/1e6, ratio)
			if ratio < 0.75 || ratio > 1.35 {
				t.Errorf("cluster=%v %s: accounted/heap = %.2f, want within [0.75, 1.35]", cluster, w.name, ratio)
			}
			runtime.KeepAlive(s)
			s.Stop()
		}
	}
}

// TestMemoryLimitReflectsRealMemory: a node filled with small keys until a
// write is rejected holds data whose heap stays close to the limit (it used to
// reach five times the limit).
func TestMemoryLimitReflectsRealMemory(t *testing.T) {
	if lsmTestDir != "" {
		t.Skip("memory-mode limit")
	}
	const limit = 32 << 20
	before := liveHeap()
	s := NewLockFreeStore(&Limits{MaxKeySize: 1024, MaxValueSize: 1 << 20, MaxMemoryUsage: limit})
	defer s.Stop()
	rejected := false
	for i := 0; i < 2000000; i++ {
		if err := s.Set(fmt.Sprintf("key:%012d", i), fmt.Sprintf("val:%012d", i)); err != nil {
			rejected = true
			break
		}
	}
	if !rejected {
		t.Fatal("the limit was never reached")
	}
	real := liveHeap() - before
	t.Logf("limit %d MB, %d keys, heap %.1f MB", limit>>20, s.GetKeyCount(), float64(real)/1e6)
	if float64(real) > 1.34*limit || float64(real) < 0.7*limit {
		t.Fatalf("heap at the limit is %.1f MB for a %d MB limit", float64(real)/1e6, limit>>20)
	}
	runtime.KeepAlive(s)
}

// TestCRDTListAccountingReturnsToBaseline: writes to a replicated list change
// accounted memory by what they add or remove. Each write used to add the
// list's whole size again.
func TestCRDTListAccountingReturnsToBaseline(t *testing.T) {
	s := createTestStore()
	defer s.Stop()
	s.SetLocalOrigin(7)
	base := s.GetMemoryUsage()
	for i := 0; i < 200; i++ {
		s.RPush("l", fmt.Sprintf("value-%04d", i))
	}
	grown := s.GetMemoryUsage() - base
	if perElem := grown / 200; perElem < 100 || perElem > 400 {
		t.Fatalf("a 200-element replicated list is accounted at %d bytes per element", perElem)
	}
	for i := 0; i < 50; i++ {
		s.LPop("l", 1)
		s.LSet("l", 0, "changed")
	}
	s.Delete("l")
	if got := s.GetMemoryUsage(); got != base {
		t.Fatalf("memory after deleting the list = %d, want the baseline %d", got, base)
	}
	if n := s.GetKeyCount(); n != 0 {
		t.Fatalf("%d keys left", n)
	}
}
