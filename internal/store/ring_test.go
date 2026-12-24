package store

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"
)

// TestRingAndDequeIndexOpsMatchSlice drives the ring and the deque with random
// inserts and removals at random indexes and compares both with a plain slice.
func TestRingAndDequeIndexOpsMatchSlice(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 50; round++ {
		var r ring[string]
		d := NewDeque()
		var model []string
		var size int64
		for step := 0; step < 400; step++ {
			if len(model) == 0 || rng.Intn(5) < 3 {
				i := rng.Intn(len(model) + 1)
				switch rng.Intn(4) { // favor the ends, as lists do
				case 0:
					i = 0
				case 1:
					i = len(model)
				}
				v := fmt.Sprintf("v%d-%d", round, step)
				r.insertAt(i, v)
				d.InsertAt(i, v)
				model = append(model[:i], append([]string{v}, model[i:]...)...)
				size += int64(len(v))
			} else {
				i := rng.Intn(len(model))
				switch rng.Intn(4) {
				case 0:
					i = 0
				case 1:
					i = len(model) - 1
				}
				size -= int64(len(model[i]))
				r.removeAt(i)
				d.RemoveAt(i)
				model = append(model[:i], model[i+1:]...)
			}
			got := make([]string, r.len())
			for i := range got {
				got[i] = r.at(i)
			}
			if len(model) == 0 {
				model = nil
			}
			if len(got) != len(model) || (len(model) > 0 && !reflect.DeepEqual(got, model)) {
				t.Fatalf("round %d step %d: ring = %v, want %v", round, step, got, model)
			}
			if ds := d.ToSlice(); len(ds) != len(model) || (len(model) > 0 && !reflect.DeepEqual(ds, model)) {
				t.Fatalf("round %d step %d: deque = %v, want %v", round, step, ds, model)
			}
			if d.contentSize != size {
				t.Fatalf("round %d step %d: deque content size %d, want %d", round, step, d.contentSize, size)
			}
		}
	}
}
