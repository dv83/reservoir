package store

import (
	"encoding/binary"

	"reservoir/internal/lsmengine"
	"reservoir/pkg/logger"
)

// Per-element records for large sets and hashes (add-lsm-storage, task 5.3).
//
// A key's record normally holds its whole value, so a write to a container
// re-encodes all of it. A set or hash with more than lsmSplitThreshold entries
// is stored split instead: the key's record keeps a header (type, stamps,
// size) and every element has its own record under
//
//	'e' | shard | uvarint(len(key)) | key | element
//
// A flush then writes only the elements changed since the last one. The
// containers track those (dirty; nil means "rewrite everything") through the
// mutation helpers of container_bytes.go. The cache still holds a container
// whole: loading a split key reads its header and scans its elements.
//
// A container stays split until its key is deleted or its value replaced; the
// element records are then removed with one range delete (dropElems).

const lsmKindElem byte = 'e'

// lsmSplitThreshold is the entry count above which a set or hash is stored as
// per-element records. A variable so tests can exercise the split form.
var lsmSplitThreshold = 128

func elemPrefix(shard byte, key string) []byte {
	b := make([]byte, 0, 2+binary.MaxVarintLen32+len(key)+16)
	b = append(b, lsmKindElem, shard)
	b = binary.AppendUvarint(b, uint64(len(key)))
	return append(b, key...)
}

const (
	elemMember  = 1 << 0 // set: in Elements; hash: in Fields
	elemAdd     = 1 << 1 // set: has an add stamp; hash: has a CRDT entry
	elemRemove  = 1 << 2 // set: has a remove stamp; hash: the CRDT entry is a delete
	elemVersion = 1
)

func mark(dirty map[string]struct{}, elem string) {
	if dirty != nil {
		dirty[elem] = struct{}{}
	}
}

// startTracking begins (or restarts) recording changed elements. The caller
// holds the shard write lock or owns the value.
func (sv *SetValue) startTracking() {
	if sv.dirty == nil {
		sv.dirty = make(map[string]struct{})
	} else {
		clear(sv.dirty)
	}
	if sv.crdt != nil {
		sv.crdt.dirty = sv.dirty
	}
}

func (hv *HashValue) startTracking() {
	if hv.dirty == nil {
		hv.dirty = make(map[string]struct{})
	} else {
		clear(hv.dirty)
	}
	if hv.crdt != nil {
		hv.crdt.dirty = hv.dirty
	}
}

// stopTracking forgets what changed: the next flush rewrites every element.
func (sv *SetValue) stopTracking() {
	sv.dirty = nil
	if sv.crdt != nil {
		sv.crdt.dirty = nil
	}
}

func (hv *HashValue) stopTracking() {
	hv.dirty = nil
	if hv.crdt != nil {
		hv.crdt.dirty = nil
	}
}

func (sv *SetValue) entries() int {
	n := len(sv.Elements)
	if sv.crdt != nil && len(sv.crdt.adds)+len(sv.crdt.removes) > n {
		n = len(sv.crdt.adds) + len(sv.crdt.removes)
	}
	return n
}

func (hv *HashValue) entries() int {
	n := len(hv.Fields)
	if hv.crdt != nil && len(hv.crdt.fields) > n {
		n = len(hv.crdt.fields)
	}
	return n
}

// isSplit reports whether v is a container stored as per-element records.
func isSplit(v *StoredValue) bool {
	if v == nil {
		return false
	}
	switch v.Type {
	case ValueTypeSet:
		return v.SetVal != nil && v.SetVal.split
	case ValueTypeHash:
		return v.HashVal != nil && v.HashVal.split
	}
	return false
}

// encodeElem returns elem's record, or nil if nothing about it is left.
func (sv *SetValue) encodeElem(elem string) []byte {
	var flags byte
	if _, ok := sv.Elements[elem]; ok {
		flags |= elemMember
	}
	var add, rem hlcStamp
	if sv.crdt != nil {
		var ok bool
		if add, ok = sv.crdt.adds[elem]; ok {
			flags |= elemAdd
		}
		if rem, ok = sv.crdt.removes[elem]; ok {
			flags |= elemRemove
		}
	}
	if flags == 0 {
		return nil
	}
	e := &encoder{b: make([]byte, 0, 24)}
	e.byte(elemVersion)
	e.byte(flags)
	if flags&elemAdd != 0 {
		e.stamp(add)
	}
	if flags&elemRemove != 0 {
		e.stamp(rem)
	}
	return e.b
}

func (sv *SetValue) decodeElem(elem string, b []byte) error {
	d := &decoder{b: b}
	if d.byte() != elemVersion {
		return errCodec
	}
	flags := d.byte()
	var add, rem hlcStamp
	if flags&elemAdd != 0 {
		add = d.stamp()
	}
	if flags&elemRemove != 0 {
		rem = d.stamp()
	}
	if d.err != nil || len(d.b) != 0 || (flags&(elemAdd|elemRemove) != 0 && sv.crdt == nil) {
		return errCodec
	}
	if flags&elemMember != 0 && sv.putElem(elem) {
		sv.totalSize++
	}
	if flags&elemAdd != 0 {
		sv.crdt.putAdd(elem, add)
	}
	if flags&elemRemove != 0 {
		sv.crdt.putRemove(elem, rem)
	}
	return nil
}

func (hv *HashValue) encodeElem(field string) []byte {
	var flags byte
	value, ok := hv.Fields[field]
	if ok {
		flags |= elemMember
	}
	var cf hashField
	if hv.crdt != nil {
		if cf, ok = hv.crdt.fields[field]; ok {
			flags |= elemAdd
			if cf.deleted {
				flags |= elemRemove
			}
		}
	}
	if flags == 0 {
		return nil
	}
	e := &encoder{b: make([]byte, 0, 24+len(value)+len(cf.value))}
	e.byte(elemVersion)
	e.byte(flags)
	if flags&elemMember != 0 {
		e.str(value)
	}
	if flags&elemAdd != 0 {
		e.stamp(cf.stamp)
		if !cf.deleted {
			e.str(cf.value)
		}
	}
	return e.b
}

func (hv *HashValue) decodeElem(field string, b []byte) error {
	d := &decoder{b: b}
	if d.byte() != elemVersion {
		return errCodec
	}
	flags := d.byte()
	var value string
	var cf hashField
	if flags&elemMember != 0 {
		value = d.str()
	}
	if flags&elemAdd != 0 {
		cf.stamp = d.stamp()
		if flags&elemRemove != 0 {
			cf.deleted = true
		} else {
			cf.value = d.str()
		}
	}
	if d.err != nil || len(d.b) != 0 || (flags&elemAdd != 0 && hv.crdt == nil) {
		return errCodec
	}
	if flags&elemMember != 0 {
		hv.putField(field, value)
	}
	if flags&elemAdd != 0 {
		hv.crdt.putField(field, cf)
	}
	return nil
}

// completeValue loads the elements of a split container whose header was just
// decoded, and starts change tracking. A no-op for any other value.
func (s *LockFreeStore) completeValue(sh *LockFreeShard, key string, v *StoredValue) {
	if !isSplit(v) {
		return
	}
	prefix := elemPrefix(sh.idx, key)
	var decode func(string, []byte) error
	if v.Type == ValueTypeSet {
		decode = v.SetVal.decodeElem
	} else {
		decode = v.HashVal.decodeElem
	}
	err := s.engine.ScanPrefix(prefix, func(k, b []byte) bool {
		if err := decode(string(k[len(prefix):]), b); err != nil {
			logger.Error("LSM storage: element record of %q is corrupt: %v", key, err)
		}
		return true
	})
	if err != nil {
		logger.Error("LSM storage: element scan of %q failed: %v", key, err)
	}
	if v.Type == ValueTypeSet {
		v.SetVal.startTracking()
	} else {
		v.HashVal.startTracking()
	}
}

// flushElements writes key's element records for a set or hash that is, or
// now becomes, split, and reports whether the key's record must be a header.
// For any other value it does nothing and reports false. The caller holds the
// shard write lock. dropped says the key's element records were range-deleted
// earlier in this batch (the key was deleted or replaced in this section), so
// whatever is stored now must be written in full.
func (s *LockFreeStore) flushElements(b *lsmengine.Batch, sh *LockFreeShard, key string, v *StoredValue, dropped bool) bool {
	var (
		split   *bool
		dirty   map[string]struct{}
		entries int
		encode  func(string) []byte
		all     func(func(string))
		restart func()
	)
	switch {
	case v.Type == ValueTypeSet && v.SetVal != nil:
		c := v.SetVal
		c.mu.Lock()
		defer c.mu.Unlock()
		split, dirty, entries, encode, restart = &c.split, c.dirty, c.entries(), c.encodeElem, c.startTracking
		all = func(fn func(string)) {
			for e := range c.Elements {
				fn(e)
			}
			if c.crdt != nil {
				for e := range c.crdt.adds {
					fn(e)
				}
				for e := range c.crdt.removes {
					fn(e)
				}
			}
		}
	case v.Type == ValueTypeHash && v.HashVal != nil:
		c := v.HashVal
		c.mu.Lock()
		defer c.mu.Unlock()
		split, dirty, entries, encode, restart = &c.split, c.dirty, c.entries(), c.encodeElem, c.startTracking
		all = func(fn func(string)) {
			for f := range c.Fields {
				fn(f)
			}
			if c.crdt != nil {
				for f := range c.crdt.fields {
					fn(f)
				}
			}
		}
	default:
		return false
	}
	defer restart()
	if !*split && entries <= lsmSplitThreshold {
		return false
	}
	prefix := elemPrefix(sh.idx, key)
	write := func(elem string) {
		k := append(prefix[:len(prefix):len(prefix)], elem...)
		if enc := encode(elem); enc != nil {
			b.Set(k, enc)
		} else {
			b.Delete(k)
		}
	}
	switch {
	case *split && dirty != nil && !dropped:
		for elem := range dirty {
			write(elem)
		}
	case *split:
		// Tracking was lost (the container was rebuilt) or the records were
		// dropped: start over.
		if !dropped {
			b.DeletePrefix(prefix)
		}
		all(write)
	default:
		// Becoming split. Any element records of a previous value of this
		// key were range-deleted through dropElems.
		all(write)
		*split = true
	}
	return true
}
