package store

import "sort"

// rgaList is a sequence CRDT for Redis lists. Because the only list mutations
// insert at the ends (LPUSH/RPUSH — there is no middle insert), every element
// can be given a self-contained, immutable position at creation instead of a
// reference to a neighbor: append takes maxPos+1, prepend takes minPos-1. The
// visible list is that set of elements sorted by (pos, id), so every replica
// orders the same elements identically — convergence holds by construction, with
// no causal delivery requirement.
//
// Deletes are per-element tombstones keyed by the element id, so an insert that
// arrives after its own delete cannot resurrect the element. Element values can
// be replaced (LSET) under a per-element last-write-wins stamp.
//
// Known boundary: two nodes that concurrently push several elements can have
// those runs interleave in the merged order (the classic sequence-CRDT
// interleaving anomaly). Every element still survives and the order is
// deterministic on all replicas; it is simply not guaranteed to keep each node's
// run contiguous.
//
// Besides the element map, the list keeps derived state so that a write does
// not reprocess the whole list (speed-up-cluster-lists): the live elements in
// list order, the live count and the position bounds. Changes to the order
// are also recorded as view steps, which the owning ListValue applies to its
// read deque instead of rebuilding it.
type rgaList struct {
	elems map[hlcStamp]*rgaElem

	// order holds the live elements sorted by (pos, id). It is valid unless
	// stale (a decoded list), in which case it is built by sorting on first
	// use.
	order seq[*rgaElem]
	stale bool

	live           int
	minPos, maxPos int64
	hasPos         bool

	// steps are the order changes not yet applied to the read view; rebuild
	// means they are incomplete and the view must be rebuilt from values().
	steps   []viewStep
	rebuild bool
}

// viewStep is one change to the list's visible order.
type viewStep struct {
	kind  uint8 // stepInsert, stepRemove, stepSet
	index int
	value string
}

const (
	stepInsert = iota
	stepRemove
	stepSet
)

// rgaElem is one list element. id is its globally-unique creation stamp (also
// the final ordering tiebreak); pos is its dense-ish ordering key; valStamp is
// the last-write-wins stamp of its value (creation, then any LSET). A tombstone
// carries deleted=true and may be a placeholder (no pos/value) recorded by a
// delete that arrived before the element itself.
type rgaElem struct {
	id       hlcStamp
	pos      int64
	value    string
	valStamp hlcStamp
	deleted  bool
	// delTime is the local unix-nanos time this node tombstoned the element,
	// used only for tombstone GC. It is never replicated (each node ages its own
	// tombstones from when it learned of the delete), so element ids can stay a
	// synthetic counter rather than a wall clock.
	delTime int64
}

func newRGAList() *rgaList {
	return &rgaList{elems: make(map[hlcStamp]*rgaElem)}
}

// elemLess is the list order: position, then id.
func elemLess(a, b *rgaElem) bool {
	if a.pos != b.pos {
		return a.pos < b.pos
	}
	return b.id.After(a.id)
}

// reindex recomputes the derived state from the element map, for a list whose
// map was filled directly (decoding). The order is left stale and built on
// first use; the read view is taken to be in step already.
func (r *rgaList) reindex() {
	r.live, r.hasPos = 0, false
	for _, e := range r.elems {
		r.notePos(e.pos)
		if !e.deleted {
			r.live++
		}
	}
	r.stale = true
	r.order.fill(nil)
	r.steps, r.rebuild = nil, false
}

// notePos widens the position bounds to include pos. The bounds cover every
// element ever seen (tombstones and delete placeholders at pos 0 included) and
// only move outward, so a new push is ordered beyond all of them.
func (r *rgaList) notePos(pos int64) {
	if !r.hasPos {
		r.minPos, r.maxPos, r.hasPos = pos, pos, true
		return
	}
	if pos < r.minPos {
		r.minPos = pos
	}
	if pos > r.maxPos {
		r.maxPos = pos
	}
}

// ensureOrder rebuilds a stale order by sorting the live elements.
func (r *rgaList) ensureOrder() {
	if !r.stale {
		return
	}
	items := make([]*rgaElem, 0, r.live)
	for _, e := range r.elems {
		if !e.deleted {
			items = append(items, e)
		}
	}
	sort.Slice(items, func(i, j int) bool { return elemLess(items[i], items[j]) })
	r.order.fill(items)
	r.stale = false
}

// goStale gives up on incremental maintenance until the next use of the order.
func (r *rgaList) goStale() {
	r.stale, r.rebuild = true, true
	r.steps = r.steps[:0]
	r.order.fill(nil)
}

func (r *rgaList) step(kind uint8, index int, value string) {
	if r.rebuild {
		return
	}
	if len(r.steps) > r.live+64 { // nobody is consuming them, or a huge batch
		r.rebuild, r.steps = true, r.steps[:0]
		return
	}
	r.steps = append(r.steps, viewStep{kind: kind, index: index, value: value})
}

// find returns where e is in the order: its index and position inside the
// seq, or index -1 if it is not where the order says it should be (which
// would mean the order is corrupt).
func (r *rgaList) find(e *rgaElem) (i, ci, off int) {
	n := r.order.len()
	if n > 0 && r.order.at(0) == e {
		return 0, 0, 0
	}
	i, ci, off = r.order.search(func(x *rgaElem) bool { return !elemLess(x, e) })
	if i < n && r.order.chunks.at(ci).at(off) == e {
		return i, ci, off
	}
	return -1, 0, 0
}

// addLive records that e has become a visible element.
func (r *rgaList) addLive(e *rgaElem) {
	r.live++
	if r.stale {
		r.rebuild = true
		return
	}
	n := r.order.len()
	switch {
	case n == 0 || elemLess(r.order.at(n-1), e): // the usual push at the tail
		r.order.insertAt(n, e)
		r.step(stepInsert, n, e.value)
	case elemLess(e, r.order.at(0)): // or at the head
		r.order.insertAt(0, e)
		r.step(stepInsert, 0, e.value)
	default: // a concurrent push from another node lands in between
		i, ci, off := r.order.search(func(x *rgaElem) bool { return !elemLess(x, e) })
		r.order.insertIn(ci, off, e)
		r.step(stepInsert, i, e.value)
	}
}

// dropLive records that e is no longer visible. Call it before changing e.
func (r *rgaList) dropLive(e *rgaElem) {
	r.live--
	if r.stale {
		r.rebuild = true
		return
	}
	i, ci, off := r.find(e)
	if i < 0 {
		r.goStale()
		return
	}
	if i == 0 || i == r.order.len()-1 {
		r.order.removeAt(i)
	} else {
		r.order.removeIn(ci, off)
	}
	r.step(stepRemove, i, "")
}

// valueChanged records a new value for the live element e.
func (r *rgaList) valueChanged(e *rgaElem) {
	if r.stale {
		r.rebuild = true
		return
	}
	i, _, _ := r.find(e)
	if i < 0 {
		r.goStale()
		return
	}
	r.step(stepSet, i, e.value)
}

// takeView returns the steps that bring the read view up to date and clears
// them; rebuild means the view must be rebuilt from values() instead.
func (r *rgaList) takeView() (steps []viewStep, rebuild bool) {
	steps, rebuild = r.steps, r.rebuild
	r.steps, r.rebuild = r.steps[:0], false
	return steps, rebuild
}

// first, last and at return live elements by visible index (nil if none).
func (r *rgaList) first() *rgaElem { return r.at(0) }

func (r *rgaList) last() *rgaElem { return r.at(r.live - 1) }

func (r *rgaList) at(i int) *rgaElem {
	r.ensureOrder()
	if i < 0 || i >= r.order.len() {
		return nil
	}
	return r.order.at(i)
}

// posBounds returns the min and max pos over all elements seen. ok is false
// when there have been none.
func (r *rgaList) posBounds() (min, max int64, ok bool) {
	return r.minPos, r.maxPos, r.hasPos
}

// localAppend assigns a tail position to a new element and inserts it, returning
// the element descriptor to replicate. If a tombstone already exists for id the
// element stays deleted.
func (r *rgaList) localAppend(id hlcStamp, value string) rgaElem {
	pos := int64(0)
	if _, max, ok := r.posBounds(); ok {
		pos = max + 1
	}
	return r.insertPositioned(id, pos, value)
}

// localPrepend assigns a head position to a new element and inserts it.
func (r *rgaList) localPrepend(id hlcStamp, value string) rgaElem {
	pos := int64(0)
	if min, _, ok := r.posBounds(); ok {
		pos = min - 1
	}
	return r.insertPositioned(id, pos, value)
}

func (r *rgaList) insertPositioned(id hlcStamp, pos int64, value string) rgaElem {
	r.notePos(pos)
	if cur, ok := r.elems[id]; ok {
		if cur.deleted {
			// A tombstone already won: keep it deleted but record the
			// position/value so the state is complete.
			cur.pos, cur.value, cur.valStamp = pos, value, id
			return *cur
		}
		r.dropLive(cur) // re-insert of a live id: replace it
	}
	e := &rgaElem{id: id, pos: pos, value: value, valStamp: id}
	r.elems[id] = e
	r.addLive(e)
	return *e
}

// applyInsert applies a replicated element. It is idempotent and tombstone-aware:
// a tombstoned id stays deleted, an unseen id is added, an already-present id is
// left as-is.
func (r *rgaList) applyInsert(e rgaElem) {
	cur, ok := r.elems[e.id]
	if !ok {
		cp := e
		r.elems[e.id] = &cp
		r.notePos(cp.pos)
		if !cp.deleted {
			r.addLive(&cp)
		}
		return
	}
	if cur.deleted {
		// Fill in position/value for a delete placeholder without resurrecting.
		if cur.pos == 0 && cur.value == "" {
			cur.pos, cur.value, cur.valStamp = e.pos, e.value, e.valStamp
			r.notePos(cur.pos)
		}
		return
	}
	// Already present and live: keep the newer value under LWW.
	if e.valStamp.After(cur.valStamp) {
		cur.value, cur.valStamp = e.value, e.valStamp
		r.valueChanged(cur)
	}
}

// applyDelete tombstones the element id, recording a placeholder if the element
// has not arrived yet so a later insert cannot resurrect it.
func (r *rgaList) applyDelete(id hlcStamp) {
	r.applyDeleteAt(id, 0)
}

// applyDeleteAt tombstones the element id and stamps the local deletion time
// (unix nanos) used for GC. atNanos of 0 leaves the tombstone un-GC-able (used
// by pure tests).
func (r *rgaList) applyDeleteAt(id hlcStamp, atNanos int64) {
	if cur, ok := r.elems[id]; ok {
		if !cur.deleted {
			r.dropLive(cur)
		}
		cur.deleted = true
		if cur.delTime == 0 {
			cur.delTime = atNanos
		}
		return
	}
	r.elems[id] = &rgaElem{id: id, deleted: true, delTime: atNanos}
	r.notePos(0)
}

// gcTombstones removes tombstones whose local deletion time predates
// cutoffNanos, and reports whether the list is now fully empty (no elements at
// all) so the caller can reclaim the key. Same bounded tradeoff as the other
// CRDTs: a delivery delayed past the retention window can resurrect an element.
func (r *rgaList) gcTombstones(cutoffNanos int64) (pruned int, empty bool) {
	for id, e := range r.elems {
		if e.deleted && e.delTime > 0 && e.delTime < cutoffNanos {
			delete(r.elems, id)
			pruned++
		}
	}
	return pruned, len(r.elems) == 0
}

// setValue replaces the value of a live element under last-write-wins, returning
// whether it was applied.
func (r *rgaList) setValue(id hlcStamp, value string, stamp hlcStamp) bool {
	cur, ok := r.elems[id]
	if !ok || cur.deleted {
		return false
	}
	if stamp.After(cur.valStamp) {
		cur.value, cur.valStamp = value, stamp
		r.valueChanged(cur)
		return true
	}
	return false
}

// visible returns the live elements in list order (pos, then id).
func (r *rgaList) visible() []rgaElem {
	r.ensureOrder()
	out := make([]rgaElem, 0, r.order.len())
	for _, e := range r.order.appendRange(nil, 0, r.order.len()) {
		out = append(out, *e)
	}
	return out
}

// values returns the visible element values in list order.
func (r *rgaList) values() []string {
	r.ensureOrder()
	out := make([]string, 0, r.order.len())
	for _, e := range r.order.appendRange(nil, 0, r.order.len()) {
		out = append(out, e.value)
	}
	return out
}

// length returns the number of visible elements.
func (r *rgaList) length() int {
	return r.live
}
