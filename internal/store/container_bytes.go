package store

import "unsafe"

// Incremental payload sizes for sets and hashes. MemoryUsage used to walk every
// element on each call, and every write calls it, so a write to a container of
// n elements cost O(n) and filling one was quadratic. Each container (and its
// CRDT) now keeps a byte count that the helpers below update as elements
// change; every mutation of these maps must go through them.

var stampBytes = int64(unsafe.Sizeof(hlcStamp{}))

// fieldMem is a hash field's accounted size: both allocations and its map entry.
func fieldMem(field, value string) int64 {
	return allocSize(int64(len(field))) + allocSize(int64(len(value))) + hashFieldOverhead
}

// putElem adds elem to the materialized members if absent. The caller holds sv.mu.
func (sv *SetValue) putElem(elem string) bool {
	if _, ok := sv.Elements[elem]; ok {
		return false
	}
	sv.Elements[elem] = struct{}{}
	sv.bytes += allocSize(int64(len(elem))) + setElemOverhead
	mark(sv.dirty, elem)
	return true
}

// dropElem removes elem from the materialized members if present. The caller
// holds sv.mu.
func (sv *SetValue) dropElem(elem string) bool {
	if _, ok := sv.Elements[elem]; !ok {
		return false
	}
	delete(sv.Elements, elem)
	sv.bytes -= allocSize(int64(len(elem))) + setElemOverhead
	mark(sv.dirty, elem)
	return true
}

// resetElems empties the materialized members.
func (sv *SetValue) resetElems(capacity int) {
	sv.Elements = make(map[string]struct{}, capacity)
	sv.bytes = 0
	sv.totalSize = 0
	sv.stopTracking() // the next LSM flush rewrites every element
}

func (s *lwwSet) putAdd(elem string, st hlcStamp) {
	if _, ok := s.adds[elem]; !ok {
		s.bytes += int64(len(elem)) + stampBytes + setStampOverhead
	}
	s.adds[elem] = st
	mark(s.dirty, elem)
}

func (s *lwwSet) putRemove(elem string, st hlcStamp) {
	if _, ok := s.removes[elem]; !ok {
		s.bytes += int64(len(elem)) + stampBytes + setStampOverhead
	}
	s.removes[elem] = st
	mark(s.dirty, elem)
}

func (s *lwwSet) dropAdd(elem string) {
	if _, ok := s.adds[elem]; ok {
		delete(s.adds, elem)
		mark(s.dirty, elem)
		s.bytes -= int64(len(elem)) + stampBytes + setStampOverhead
	}
}

func (s *lwwSet) dropRemove(elem string) {
	if _, ok := s.removes[elem]; ok {
		delete(s.removes, elem)
		mark(s.dirty, elem)
		s.bytes -= int64(len(elem)) + stampBytes + setStampOverhead
	}
}

// putField sets field to value in the materialized fields and reports whether
// the field is new. The caller holds hv.mu.
func (hv *HashValue) putField(field, value string) bool {
	old, existed := hv.Fields[field]
	if existed {
		hv.bytes -= fieldMem(field, old)
	}
	hv.Fields[field] = value
	mark(hv.dirty, field)
	hv.bytes += fieldMem(field, value)
	return !existed
}

// dropField removes field from the materialized fields if present.
func (hv *HashValue) dropField(field string) bool {
	old, ok := hv.Fields[field]
	if !ok {
		return false
	}
	delete(hv.Fields, field)
	mark(hv.dirty, field)
	hv.bytes -= fieldMem(field, old)
	return true
}

// resetFields empties the materialized fields.
func (hv *HashValue) resetFields(capacity int) {
	hv.Fields = make(map[string]string, capacity)
	hv.bytes = 0
	hv.stopTracking() // the next LSM flush rewrites every field
}

func (h *lwwHash) putField(field string, f hashField) {
	if old, ok := h.fields[field]; ok {
		h.bytes -= int64(len(field)+len(old.value)) + stampBytes + hashStampOverhead
	}
	h.fields[field] = f
	mark(h.dirty, field)
	h.bytes += int64(len(field)+len(f.value)) + stampBytes + hashStampOverhead
}

func (h *lwwHash) dropField(field string) {
	if old, ok := h.fields[field]; ok {
		delete(h.fields, field)
		mark(h.dirty, field)
		h.bytes -= int64(len(field)+len(old.value)) + stampBytes + hashStampOverhead
	}
}

// recountBytes returns the payload sizes by walking the maps: the reference the
// incremental counts are checked against in tests.
func (sv *SetValue) recountBytes() (elems, crdt int64) {
	for e := range sv.Elements {
		elems += allocSize(int64(len(e))) + setElemOverhead
	}
	if sv.crdt != nil {
		for e := range sv.crdt.adds {
			crdt += int64(len(e)) + stampBytes + setStampOverhead
		}
		for e := range sv.crdt.removes {
			crdt += int64(len(e)) + stampBytes + setStampOverhead
		}
	}
	return elems, crdt
}

func (hv *HashValue) recountBytes() (fields, crdt int64) {
	for f, v := range hv.Fields {
		fields += fieldMem(f, v)
	}
	if hv.crdt != nil {
		for f, fl := range hv.crdt.fields {
			crdt += int64(len(f)+len(fl.value)) + stampBytes + hashStampOverhead
		}
	}
	return fields, crdt
}
