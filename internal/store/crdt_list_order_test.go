package store

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"
)

// scratchValues is the list order computed the slow way: every live element
// sorted by (pos, id).
func scratchValues(r *rgaList) []string {
	var live []*rgaElem
	for _, e := range r.elems {
		if !e.deleted {
			live = append(live, e)
		}
	}
	sort.Slice(live, func(i, j int) bool { return elemLess(live[i], live[j]) })
	out := make([]string, len(live))
	for i, e := range live {
		out[i] = e.value
	}
	return out
}

// checkListView compares the incrementally maintained order and the read
// deque of key with a from-scratch sort.
func checkListView(t *testing.T, s *LockFreeStore, key, when string) {
	t.Helper()
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	sv, ok := shard.get(key)
	if !ok || sv.Type != ValueTypeList || sv.ListVal.rga == nil {
		return
	}
	r := sv.ListVal.rga
	want := scratchValues(r)
	if got := r.values(); len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
		t.Fatalf("%s: order = %v, want %v", when, got, want)
	}
	if got := sv.ListVal.deque.ToSlice(); len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
		t.Fatalf("%s: read view = %v, want %v", when, got, want)
	}
	if r.length() != len(want) {
		t.Fatalf("%s: length = %d, want %d", when, r.length(), len(want))
	}
}

// TestListOrderIndexMatchesSort (speed-up-cluster-lists): three nodes run
// random list operations and exchange deltas reordered and duplicated. After
// every step each node's incremental order and read view equal a from-scratch
// sort of its elements, and once everything is delivered the nodes agree.
func TestListOrderIndexMatchesSort(t *testing.T) {
	for seed := int64(1); seed <= 12; seed++ {
		rng := rand.New(rand.NewSource(seed))
		nodes := []*LockFreeStore{newListCRDTStore(1), newListCRDTStore(2), newListCRDTStore(3)}
		type msg struct {
			to    int
			delta ListDelta
		}
		var inflight []msg
		drain := func(from int) {
			if d, ok := nodes[from].DrainListDelta("l"); ok {
				for to := range nodes {
					if to != from {
						inflight = append(inflight, msg{to, d})
						if rng.Intn(4) == 0 {
							inflight = append(inflight, msg{to, d}) // duplicate
						}
					}
				}
			}
		}
		deliver := func(n int) {
			for ; n > 0 && len(inflight) > 0; n-- {
				i := rng.Intn(len(inflight)) // any order
				m := inflight[i]
				inflight = append(inflight[:i], inflight[i+1:]...)
				if err := nodes[m.to].ApplyListDelta("l", m.delta); err != nil {
					t.Fatalf("seed %d: apply: %v", seed, err)
				}
				checkListView(t, nodes[m.to], "l", fmt.Sprintf("seed %d after a delivery", seed))
			}
		}
		for step := 0; step < 300; step++ {
			n := rng.Intn(len(nodes))
			s := nodes[n]
			v := fmt.Sprintf("s%d-%d", seed, step)
			var op string
			switch k := rng.Intn(20); {
			case k < 6:
				op = "RPUSH"
				s.RPush("l", v, v+"b")
			case k < 10:
				op = "LPUSH"
				s.LPush("l", v)
			case k < 13:
				op = "LPOP"
				s.LPop("l", 1+rng.Intn(2))
			case k < 15:
				op = "RPOP"
				s.RPop("l", 1)
			case k < 17:
				op = "LSET"
				if ln, _ := s.LLen("l"); ln > 0 {
					s.LSet("l", rng.Int63n(ln), v)
				}
			case k < 18:
				op = "LREM"
				if vals, _ := s.LRange("l", 0, -1); len(vals) > 0 {
					s.LRem("l", 0, vals[rng.Intn(len(vals))])
				}
			case k < 19:
				op = "LTRIM"
				if ln, _ := s.LLen("l"); ln > 6 {
					s.LTrim("l", 1, ln-2)
				}
			default:
				op = "RPUSHUNIQUE"
				s.RPushUnique("l", v, v)
			}
			checkListView(t, s, "l", fmt.Sprintf("seed %d step %d %s on node %d", seed, step, op, n))
			drain(n)
			deliver(rng.Intn(4))
		}
		for from := range nodes {
			drain(from)
		}
		deliver(len(inflight) + 1)
		want := lrange(t, nodes[0], "l")
		for i, s := range nodes {
			if got := lrange(t, s, "l"); len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
				t.Fatalf("seed %d: node %d = %v, node 0 = %v", seed, i, got, want)
			}
			s.Stop()
		}
	}
}

// TestLargeReplicatedListEndOpsAreCheap (speed-up-cluster-lists): pushes and
// pops on a replicated list of 300K elements cost about what they cost on a
// short one. Each used to re-sort the whole list.
func TestLargeReplicatedListEndOpsAreCheap(t *testing.T) {
	if lsmTestDir != "" {
		t.Skip("the LSM checker makes every write O(shard)")
	}
	queueOps := func(s *LockFreeStore, key string, n int) time.Duration {
		start := time.Now()
		for i := 0; i < n; i++ {
			s.RPush(key, "value")
			s.LPop(key, 1)
			s.LPush(key, "value")
			s.RPop(key, 1)
			s.DrainListDelta(key)
		}
		return time.Since(start)
	}
	s := newListCRDTStore(1)
	defer s.Stop()
	batch := make([]string, 1000)
	for i := range batch {
		batch[i] = fmt.Sprintf("value-%04d", i)
	}
	for i := 0; i < 300; i++ {
		s.RPush("big", batch...)
		s.DrainListDelta("big")
	}
	s.RPush("small", batch[:10]...)
	s.DrainListDelta("small")

	const ops = 5000
	small := queueOps(s, "small", ops)
	big := queueOps(s, "big", ops)
	t.Logf("%d queue rounds: small list %v, 300K-element list %v", ops, small, big)
	if big > 5*small+50*time.Millisecond {
		t.Fatalf("end operations on a 300K-element replicated list took %v, on a 10-element list %v", big, small)
	}
	if n, _ := s.LLen("big"); n != 300000 {
		t.Fatalf("LLen = %d, want 300000", n)
	}
}

// TestInterleavedCatchUpIsCheap (speed-up-cluster-lists): a node that pushed
// 100K elements of its own while behind on a peer's pushes then receives the
// peer's elements, each landing in the middle of its list. Applying them
// costs about what tail pushes cost; a flat array made it 700 a second.
func TestInterleavedCatchUpIsCheap(t *testing.T) {
	if lsmTestDir != "" {
		t.Skip("the LSM checker makes every write O(shard)")
	}
	a, b := newListCRDTStore(1), newListCRDTStore(2)
	defer a.Stop()
	defer b.Stop()
	const n = 200000
	deltas := make([]ListDelta, 0, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		a.RPush("l", fmt.Sprintf("a-%06d", i))
		d, _ := a.DrainListDelta("l")
		deltas = append(deltas, d)
	}
	tailPushes := time.Since(start)
	for _, d := range deltas[:n/2] {
		b.ApplyListDelta("l", d)
	}
	for i := 0; i < n/2; i++ {
		b.RPush("l", fmt.Sprintf("b-%06d", i))
		d, _ := b.DrainListDelta("l")
		a.ApplyListDelta("l", d)
	}
	start = time.Now()
	for _, d := range deltas[n/2:] {
		b.ApplyListDelta("l", d)
	}
	catchUp := time.Since(start)
	t.Logf("%d tail pushes %v; %d interleaving applies %v", n, tailPushes, n/2, catchUp)
	if catchUp > 3*tailPushes+200*time.Millisecond {
		t.Fatalf("applying %d interleaving elements took %v (%d tail pushes take %v)", n/2, catchUp, n, tailPushes)
	}
	la, lb := lrange(t, a, "l"), lrange(t, b, "l")
	if len(la) != n+n/2 || !reflect.DeepEqual(la, lb) {
		t.Fatalf("nodes differ: %d and %d elements", len(la), len(lb))
	}
	checkListView(t, a, "l", "node a")
	checkListView(t, b, "l", "node b")
}
