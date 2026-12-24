package store

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"sync/atomic"
	"time"

	pkgErrors "reservoir/pkg/errors"
	"reservoir/pkg/logger"
	"reservoir/pkg/types"
)

// ListElemDesc is the exported, gob-friendly descriptor of one list element
// exchanged over replication and anti-entropy. Deleted=true is a tombstone
// (only the id matters); otherwise it is an insert or a value update, applied
// through the same last-write-wins path.
type ListElemDesc struct {
	IDP     int64
	IDL     uint32
	IDO     uint64
	Pos     int64
	Value   string
	VP      int64
	VL      uint32
	VO      uint64
	Deleted bool
}

// ListDelta is a batch of element descriptors — the change a list op makes, or a
// full digest for anti-entropy.
type ListDelta struct {
	Elems []ListElemDesc
	// GenP/GenL/GenO are the list incarnation's generation stamp (zero for
	// deltas from older senders or a list never reset).
	GenP int64
	GenL uint32
	GenO uint64
}

func (d ListDelta) gen() hlcStamp {
	return hlcStamp{TS: types.HLCTimestamp{Physical: d.GenP, Logical: d.GenL}, Origin: d.GenO}
}

func (lv *ListValue) withGen(d ListDelta) ListDelta {
	d.GenP, d.GenL, d.GenO = lv.gen.TS.Physical, lv.gen.TS.Logical, lv.gen.Origin
	return d
}

func descFromElem(e rgaElem) ListElemDesc {
	return ListElemDesc{
		IDP: e.id.TS.Physical, IDL: e.id.TS.Logical, IDO: e.id.Origin,
		Pos:   e.pos,
		Value: e.value,
		VP:    e.valStamp.TS.Physical, VL: e.valStamp.TS.Logical, VO: e.valStamp.Origin,
		Deleted: e.deleted,
	}
}

func (d ListElemDesc) id() hlcStamp {
	return hlcStamp{TS: types.HLCTimestamp{Physical: d.IDP, Logical: d.IDL}, Origin: d.IDO}
}

func (d ListElemDesc) valStamp() hlcStamp {
	return hlcStamp{TS: types.HLCTimestamp{Physical: d.VP, Logical: d.VL}, Origin: d.VO}
}

func (d ListElemDesc) elem() rgaElem {
	return rgaElem{id: d.id(), pos: d.Pos, value: d.Value, valStamp: d.valStamp(), deleted: d.Deleted}
}

// nextListStamp mints a unique, monotonically increasing id for a new list
// element on this node.
func (s *LockFreeStore) nextListStamp() hlcStamp {
	seq := atomic.AddUint64(&s.listSeq, 1)
	return hlcStamp{TS: types.HLCTimestamp{Physical: int64(seq)}, Origin: atomic.LoadUint64(&s.localOrigin)}
}

// isListCRDT reports whether the store maintains list CRDTs (cluster mode).
func (s *LockFreeStore) isListCRDT() bool {
	return atomic.LoadUint64(&s.localOrigin) != 0
}

// ensureListRGA returns the list's RGA, creating it (seeded from any existing
// plain deque elements at ascending positions) on first use. The caller holds
// the shard lock.
func (s *LockFreeStore) ensureListRGA(list *ListValue) *rgaList {
	if list.rga != nil {
		return list.rga
	}
	r := newRGAList()
	for _, v := range list.deque.ToSlice() {
		r.localAppend(s.nextListStamp(), v)
	}
	r.takeView() // the deque already holds these elements
	list.rga = r
	return r
}

// rematerialize brings the deque read view up to date with the RGA and
// records the changed descriptors for replication.
func (list *ListValue) rematerialize(changed []rgaElem) {
	list.syncView()
	for _, e := range changed {
		list.pending = append(list.pending, descFromElem(e))
	}
}

// syncView applies the RGA's order changes since the last call to the deque,
// or rebuilds the deque when the RGA could not track them step by step. It
// runs under lv.mu because readers (LRange/LIndex/LLen) use the deque under
// lv.mu after releasing the shard lock.
func (list *ListValue) syncView() {
	steps, rebuild := list.rga.takeView()
	if rebuild {
		newDeque := NewDequeWithElements(list.rga.values())
		list.mu.Lock()
		list.deque = newDeque
		list.mu.Unlock()
		return
	}
	if len(steps) == 0 {
		return
	}
	list.mu.Lock()
	for _, st := range steps {
		switch st.kind {
		case stepInsert:
			list.deque.InsertAt(st.index, st.value)
		case stepRemove:
			list.deque.RemoveAt(st.index)
		case stepSet:
			list.deque.Set(st.index, st.value)
		}
	}
	list.mu.Unlock()
}

// getListForWrite loads or creates the list at key for a CRDT write. Returns the
// list, its stored value (nil if new), and whether it already existed.
func (s *LockFreeStore) getListForWrite(shard *LockFreeShard, key string) (*ListValue, *StoredValue, bool, error) {
	if sv, ok := shard.get(key); ok {
		if sv.Type != ValueTypeList {
			return nil, nil, false, pkgErrors.ErrWrongType
		}
		return sv.ListVal, sv, true, nil
	}
	list := NewListValue()
	list.gen = s.resetPoint(shard, key)
	return list, nil, false, nil
}

// commitListWrite stores a new list or updates the memory accounting of an
// existing one after a CRDT mutation. The caller holds the shard lock.
func (s *LockFreeStore) commitListWrite(shard *LockFreeShard, key string, list *ListValue, sv *StoredValue, existed bool) {
	if !existed {
		newSV := newStoredList(list)
		mem := newSV.MemoryUsage()
		newSV.memorySize = mem
		shard.put(key, newSV)
		s.accountKeyAdded(shard, mem)
		return
	}
	// memorySize holds what this list is accounted at: MemoryUsage never
	// caches for lists, so without it every write added the whole list again.
	old := sv.memorySize
	sv.memorySize = 0
	sv.memorySize = sv.MemoryUsage()
	delta := sv.memorySize - old
	atomic.AddInt64(&shard.memoryUsage, delta)
	atomic.AddInt64(&s.totalMemory, delta)
}

// pushCRDT is the shared body of LPush/RPush under the CRDT: prepend=true adds
// to the head, otherwise the tail.
func (s *LockFreeStore) pushCRDT(key string, prepend bool, elements ...string) (int64, error) {
	if len(elements) == 0 {
		return 0, fmt.Errorf("wrong number of arguments for push command")
	}
	if int64(len(key)) > s.limits.MaxKeySize {
		return 0, pkgErrors.NewKeyTooLarge(int64(len(key)), s.limits.MaxKeySize)
	}
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	list, sv, existed, err := s.getListForWrite(shard, key)
	if err != nil {
		return 0, err
	}
	r := s.ensureListRGA(list)

	changed := make([]rgaElem, 0, len(elements))
	for _, el := range elements {
		var e rgaElem
		if prepend {
			e = r.localPrepend(s.nextListStamp(), el)
		} else {
			e = r.localAppend(s.nextListStamp(), el)
		}
		changed = append(changed, e)
	}
	list.rematerialize(changed)
	s.logListChanges(key, list, changed)
	s.commitListWrite(shard, key, list, sv, existed)
	return int64(r.length()), nil
}

// pushXCRDT pushes only if the list already exists and is non-empty.
func (s *LockFreeStore) pushXCRDT(key string, prepend bool, elements ...string) (int64, error) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	sv, ok := shard.get(key)
	if !ok {
		return 0, nil
	}
	if sv.Type != ValueTypeList {
		return 0, pkgErrors.ErrWrongType
	}
	list := sv.ListVal
	r := s.ensureListRGA(list)
	if r.length() == 0 {
		return 0, nil
	}
	changed := make([]rgaElem, 0, len(elements))
	for _, el := range elements {
		var e rgaElem
		if prepend {
			e = r.localPrepend(s.nextListStamp(), el)
		} else {
			e = r.localAppend(s.nextListStamp(), el)
		}
		changed = append(changed, e)
	}
	list.rematerialize(changed)
	s.logListChanges(key, list, changed)
	s.commitListWrite(shard, key, list, sv, true)
	return int64(r.length()), nil
}

// pushUniqueCRDT pushes only the elements not already present (by value).
func (s *LockFreeStore) pushUniqueCRDT(key string, prepend bool, elements ...string) (int64, error) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	list, sv, existed, err := s.getListForWrite(shard, key)
	if err != nil {
		return 0, err
	}
	r := s.ensureListRGA(list)

	present := make(map[string]struct{})
	for _, v := range r.values() {
		present[v] = struct{}{}
	}
	changed := make([]rgaElem, 0, len(elements))
	for _, el := range elements {
		if _, dup := present[el]; dup {
			continue
		}
		present[el] = struct{}{}
		var e rgaElem
		if prepend {
			e = r.localPrepend(s.nextListStamp(), el)
		} else {
			e = r.localAppend(s.nextListStamp(), el)
		}
		changed = append(changed, e)
	}
	if len(changed) == 0 && !existed {
		// Nothing added and no prior list: don't create an empty key.
		return 0, nil
	}
	list.rematerialize(changed)
	s.logListChanges(key, list, changed)
	s.commitListWrite(shard, key, list, sv, existed)
	return int64(r.length()), nil
}

// popCRDT removes up to count elements from the head (fromHead) or tail and
// returns their values, tombstoning them in the RGA.
func (s *LockFreeStore) popCRDT(key string, count int, fromHead bool) ([]string, error) {
	if count <= 0 {
		count = 1
	}
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	sv, ok := shard.get(key)
	if !ok {
		return nil, nil
	}
	if sv.Type != ValueTypeList {
		return nil, pkgErrors.ErrWrongType
	}
	list := sv.ListVal
	r := s.ensureListRGA(list)
	if r.length() == 0 {
		return nil, nil
	}
	if count > r.length() {
		count = r.length()
	}

	now := time.Now().UnixNano()
	popped := make([]string, 0, count)
	changed := make([]rgaElem, 0, count)
	for i := 0; i < count; i++ {
		end := r.last()
		if fromHead {
			end = r.first()
		}
		e := *end
		r.applyDeleteAt(e.id, now)
		e.deleted = true
		popped = append(popped, e.value)
		changed = append(changed, e)
	}
	list.rematerialize(changed)
	s.logListChanges(key, list, changed)
	s.finishListDelete(shard, key, list, sv, r)
	return popped, nil
}

// lsetCRDT replaces the value at index under last-write-wins.
func (s *LockFreeStore) lsetCRDT(key string, index int64, element string) error {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	sv, ok := shard.get(key)
	if !ok {
		return fmt.Errorf("no such key")
	}
	if sv.Type != ValueTypeList {
		return pkgErrors.ErrWrongType
	}
	list := sv.ListVal
	r := s.ensureListRGA(list)
	i := index
	if i < 0 {
		i += int64(r.length())
	}
	if i < 0 || i >= int64(r.length()) {
		return pkgErrors.ErrIndexOutOfRange
	}
	target := *r.at(int(i))
	stamp := s.nextListStamp()
	r.setValue(target.id, element, stamp)
	target.value, target.valStamp, target.deleted = element, stamp, false
	list.rematerialize([]rgaElem{target})
	s.logListChanges(key, list, []rgaElem{target})
	s.commitListWrite(shard, key, list, sv, true)
	return nil
}

// lremCRDT removes elements equal to element, honoring the Redis count sign, and
// returns how many were removed.
func (s *LockFreeStore) lremCRDT(key string, count int64, element string) (int64, error) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	sv, ok := shard.get(key)
	if !ok {
		return 0, nil
	}
	if sv.Type != ValueTypeList {
		return 0, pkgErrors.ErrWrongType
	}
	list := sv.ListVal
	r := s.ensureListRGA(list)
	vis := r.visible()

	limit := count
	fromTail := false
	if count < 0 {
		limit = -count
		fromTail = true
	}

	now := time.Now().UnixNano()
	changed := make([]rgaElem, 0)
	removeOne := func(e rgaElem) {
		r.applyDeleteAt(e.id, now)
		e.deleted = true
		changed = append(changed, e)
	}
	if fromTail {
		for i := len(vis) - 1; i >= 0; i-- {
			if vis[i].value == element {
				removeOne(vis[i])
				if limit > 0 && int64(len(changed)) >= limit {
					break
				}
			}
		}
	} else {
		for i := 0; i < len(vis); i++ {
			if vis[i].value == element {
				removeOne(vis[i])
				if limit > 0 && int64(len(changed)) >= limit {
					break
				}
			}
		}
	}
	if len(changed) == 0 {
		return 0, nil
	}
	list.rematerialize(changed)
	s.logListChanges(key, list, changed)
	s.finishListDelete(shard, key, list, sv, r)
	return int64(len(changed)), nil
}

// ltrimCRDT keeps only the visible range [start, stop] (Redis semantics),
// tombstoning everything outside it.
func (s *LockFreeStore) ltrimCRDT(key string, start, stop int64) error {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	sv, ok := shard.get(key)
	if !ok {
		return nil
	}
	if sv.Type != ValueTypeList {
		return pkgErrors.ErrWrongType
	}
	list := sv.ListVal
	r := s.ensureListRGA(list)
	n := int64(r.length())
	if n == 0 {
		return nil
	}

	// Normalize negative indices.
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	// Everything outside [start, stop] goes: a run at the tail, then a run
	// at the head, each removed from its own end.
	fromTail, fromHead := n-1-stop, start
	if start > stop {
		fromTail, fromHead = n, 0
	}

	now := time.Now().UnixNano()
	changed := make([]rgaElem, 0, fromTail+fromHead)
	drop := func(end *rgaElem) {
		e := *end
		r.applyDeleteAt(e.id, now)
		e.deleted = true
		changed = append(changed, e)
	}
	for i := int64(0); i < fromTail; i++ {
		drop(r.last())
	}
	for i := int64(0); i < fromHead; i++ {
		drop(r.first())
	}
	if len(changed) == 0 {
		return nil
	}
	list.rematerialize(changed)
	s.logListChanges(key, list, changed)
	s.finishListDelete(shard, key, list, sv, r)
	return nil
}

// finishListDelete updates accounting after a delete, reclaiming the key only if
// no live elements remain AND no tombstones are held (tombstones are retained so
// a concurrent older insert cannot resurrect an element; GC reclaims later).
func (s *LockFreeStore) finishListDelete(shard *LockFreeShard, key string, list *ListValue, sv *StoredValue, r *rgaList) {
	if r.length() == 0 && len(r.elems) == 0 {
		freed := sv.MemoryUsage()
		shard.del(key)
		atomic.AddInt64(&shard.keyCount, -1)
		atomic.AddInt64(&s.totalKeys, -1)
		atomic.AddInt64(&shard.memoryUsage, -freed)
		atomic.AddInt64(&s.totalMemory, -freed)
		return
	}
	s.commitListWrite(shard, key, list, sv, true)
}

// fullDelta returns every RGA element (live and tombstoned) as a delta, for
// anti-entropy. It returns nil for a list with no CRDT state. The caller holds
// at least the shard read lock.
func (lv *ListValue) fullDelta() *ListDelta {
	if lv.rga == nil {
		return nil
	}
	d := ListDelta{Elems: make([]ListElemDesc, 0, len(lv.rga.elems))}
	for _, e := range lv.rga.elems {
		d.Elems = append(d.Elems, descFromElem(*e))
	}
	d = lv.withGen(d)
	return &d
}

// logListChanges logs the descriptors of elements a local list op changed; see
// logListDelta. The caller holds the shard lock.
func (s *LockFreeStore) logListChanges(key string, list *ListValue, changed []rgaElem) {
	if len(changed) == 0 || atomic.LoadUint32(&s.commitLogActive) != 1 || atomic.LoadUint32(&s.recoveryActive) != 0 {
		return
	}
	elems := make([]ListElemDesc, len(changed))
	for i, e := range changed {
		elems[i] = descFromElem(e)
	}
	s.logListDelta(key, list, elems)
}

// logListDelta logs list CRDT element changes as an LDELTA entry — the
// gob-encoded descriptors plus the list's generation, the format replication
// uses — so recovery rebuilds the list with the element ids its peers know
// (replaying plain list ops would mint new ids, and anti-entropy would then
// duplicate every element). The caller holds the shard lock.
func (s *LockFreeStore) logListDelta(key string, list *ListValue, elems []ListElemDesc) {
	if len(elems) == 0 || atomic.LoadUint32(&s.commitLogActive) != 1 || atomic.LoadUint32(&s.recoveryActive) != 0 {
		return
	}
	cl, ok := s.commitLog.(CommitLogger)
	if !ok || cl == nil {
		return
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(list.withGen(ListDelta{Elems: elems})); err != nil {
		logger.Warning("commit log: failed to encode list delta for %s: %v", key, err)
		return
	}
	cl.Write("LDELTA", []byte(key), buf.Bytes())
}

// DrainListDelta returns and clears the pending replication descriptors for a
// list key. ok is false if the key is not a CRDT list or has nothing pending.
func (s *LockFreeStore) DrainListDelta(key string) (ListDelta, bool) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	sv, ok := shard.get(key)
	if !ok || sv.Type != ValueTypeList || sv.ListVal == nil || len(sv.ListVal.pending) == 0 {
		return ListDelta{}, false
	}
	delta := sv.ListVal.withGen(ListDelta{Elems: sv.ListVal.pending})
	sv.ListVal.pending = nil
	return delta, true
}

// ApplyListDelta applies a replicated list delta to the local RGA, materializing
// the result. Inserts/updates go through the LWW insert path and deletes through
// the tombstone path, so application is idempotent and order-independent.
func (s *LockFreeStore) ApplyListDelta(key string, delta ListDelta) error {
	// Never merge a write into an expired copy: reclaim it first, as the
	// node that issued the write did (see expireIfNeeded).
	s.expireIfNeeded(key)
	if len(delta.Elems) == 0 {
		return nil
	}
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	sv, existed := shard.get(key)
	in := delta.gen()
	// A delta from before the key's last reset belongs to a deleted incarnation.
	if s.resetPoint(shard, key).After(in) {
		return nil
	}
	var list *ListValue
	if existed {
		if sv.Type != ValueTypeList {
			return pkgErrors.ErrWrongType
		}
		list = sv.ListVal
		switch {
		case list.rga != nil && list.gen.After(in):
			return nil
		case in.After(list.gen):
			// The sender saw a reset this node missed: learn it and adopt the
			// sender's incarnation, dropping the local elements.
			raiseTombstone(shard, key, in)
			list.rga = newRGAList()
			list.rga.rebuild = true // the deque still shows the old incarnation
			list.pending = nil
			list.gen = in
		}
	} else {
		list = NewListValue()
		raiseTombstone(shard, key, in)
		list.gen = in
	}
	if list.rga == nil {
		list.rga = newRGAList()
		list.rga.rebuild = true // any plain elements are not part of the CRDT
	}
	r := list.rga

	now := time.Now().UnixNano()
	for _, d := range delta.Elems {
		if d.Deleted {
			r.applyDeleteAt(d.id(), now)
		} else {
			r.applyInsert(d.elem())
		}
	}
	// Update the read view without re-queuing anything for replication.
	list.syncView()
	s.logListDelta(key, list, delta.Elems)

	if r.length() == 0 && len(r.elems) == 0 {
		if existed {
			freed := sv.MemoryUsage()
			shard.del(key)
			atomic.AddInt64(&shard.keyCount, -1)
			atomic.AddInt64(&s.totalKeys, -1)
			atomic.AddInt64(&shard.memoryUsage, -freed)
			atomic.AddInt64(&s.totalMemory, -freed)
		}
		return nil
	}
	s.commitListWrite(shard, key, list, sv, existed)
	return nil
}
