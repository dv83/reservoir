package store

import (
	"math/rand"
	"sort"
	"testing"
)

// TestSeqMatchesSlice drives a seq past several chunk splits and merges with
// random inserts and removals (favoring the ends, with bursts in the middle)
// and compares it with a plain sorted slice, including search.
func TestSeqMatchesSlice(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	var s seq[int]
	var model []int
	check := func(step int) {
		if s.len() != len(model) {
			t.Fatalf("step %d: len %d, want %d", step, s.len(), len(model))
		}
		got := s.appendRange(nil, 0, s.len())
		for i := range model {
			if got[i] != model[i] {
				t.Fatalf("step %d: element %d = %d, want %d", step, i, got[i], model[i])
			}
		}
		for probe := 0; probe < 20 && len(model) > 0; probe++ {
			i := rng.Intn(len(model))
			if v := s.at(i); v != model[i] {
				t.Fatalf("step %d: at(%d) = %d, want %d", step, i, v, model[i])
			}
			if start, n := i, rng.Intn(40); true {
				if start+n > len(model) {
					n = len(model) - start
				}
				part := s.appendRange(nil, start, n)
				for j := range part {
					if part[j] != model[start+j] {
						t.Fatalf("step %d: range from %d differs at %d", step, start, j)
					}
				}
			}
			target := model[i] + rng.Intn(3) - 1
			want := sort.SearchInts(model, target)
			gi, ci, off := s.search(func(x int) bool { return x >= target })
			if gi != want {
				t.Fatalf("step %d: search(%d) = %d, want %d", step, target, gi, want)
			}
			if gi < len(model) && s.chunks.at(ci).at(off) != model[gi] {
				t.Fatalf("step %d: search(%d) position does not hold element %d", step, target, gi)
			}
		}
		for ci := 0; ci < s.chunks.len(); ci++ {
			if n := s.chunks.at(ci).len(); n == 0 || n > seqChunkMax {
				t.Fatalf("step %d: chunk %d holds %d elements", step, ci, n)
			}
		}
	}
	// Values are kept sorted so search can be checked: an insert at index i
	// takes a value between its neighbors (duplicates allowed).
	valueAt := func(i int) int {
		lo, hi := 0, 1<<40
		if i > 0 {
			lo = model[i-1]
		}
		if i < len(model) {
			hi = model[i]
		}
		return lo + (hi-lo)/2
	}
	grow := true
	for step := 0; step < 60000; step++ {
		if len(model) > 6000 {
			grow = false
		} else if len(model) < 50 {
			grow = true
		}
		insert := rng.Intn(10) < 6
		if !grow {
			insert = rng.Intn(10) < 4
		}
		if len(model) == 0 || insert {
			i := rng.Intn(len(model) + 1)
			switch rng.Intn(4) {
			case 0:
				i = 0
			case 1:
				i = len(model)
			}
			v := valueAt(i)
			s.insertAt(i, v)
			model = append(model[:i], append([]int{v}, model[i:]...)...)
		} else {
			i := rng.Intn(len(model))
			switch rng.Intn(4) {
			case 0:
				i = 0
			case 1:
				i = len(model) - 1
			}
			if got := s.removeAt(i); got != model[i] {
				t.Fatalf("step %d: removeAt(%d) = %d, want %d", step, i, got, model[i])
			}
			model = append(model[:i], model[i+1:]...)
		}
		if step%97 == 0 || len(model) < 3 {
			check(step)
		}
	}
	check(-1)
	s.fill(model)
	check(-2)
}
