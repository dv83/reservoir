package store

import (
	"hash/maphash"
	"math/bits"
)

// keyFilter is a shard's in-memory Bloom filter over the keys that have a
// record in the LSM engine (add-lsm-storage, task 5.2). A write must know
// whether its key already exists — for the key count and the key's side state —
// and for a new key that used to cost a full engine read, half of a SET. A key
// the filter has never seen has no record, so the read is skipped.
//
// Invariant: every key with a record in the engine is in its shard's filter.
// Keys are added when their record is written and never removed (a deleted
// key only costs a read the filter could have saved), so the filter is a
// superset; it is rebuilt from the engine at startup.
//
// It grows in layers: when the newest layer is full a layer twice as large is
// added; every layer adds its own false positives, a few percent in total at
// about 12 bits per key (one layer, about 1%, after a restart).
// Reads take the shard lock (shared or exclusive); adds take it exclusively.
type keyFilter struct {
	layers []*filterLayer
}

const (
	filterBitsPerKey  = 12
	filterMinCapacity = 1024
	filterProbes      = 8
)

// filterLayer is a blocked Bloom filter: each key sets filterProbes bits
// inside one 512-bit block, so a lookup touches one cache line.
type filterLayer struct {
	words    []uint64 // 8 words per block
	blocks   uint64
	count    int
	capacity int
}

func newFilterLayer(capacity int) *filterLayer {
	if capacity < filterMinCapacity {
		capacity = filterMinCapacity
	}
	blocks := uint64(capacity*filterBitsPerKey+511) / 512
	return &filterLayer{words: make([]uint64, blocks*8), blocks: blocks, capacity: capacity}
}

// block returns the index of h's first word and the probe sequence start/step.
func (l *filterLayer) locate(h uint64) (base uint64, pos, step uint32) {
	hi, _ := bits.Mul64(h, l.blocks) // uniform in [0, blocks)
	return hi * 8, uint32(h), uint32(h>>17) | 1
}

func (l *filterLayer) add(h uint64) {
	base, pos, step := l.locate(h)
	for i := 0; i < filterProbes; i++ {
		bit := pos & 511
		l.words[base+uint64(bit>>6)] |= 1 << (bit & 63)
		pos += step
	}
	l.count++
}

func (l *filterLayer) has(h uint64) bool {
	base, pos, step := l.locate(h)
	for i := 0; i < filterProbes; i++ {
		bit := pos & 511
		if l.words[base+uint64(bit>>6)]&(1<<(bit&63)) == 0 {
			return false
		}
		pos += step
	}
	return true
}

func (f *keyFilter) has(h uint64) bool {
	for _, l := range f.layers {
		if l.has(h) {
			return true
		}
	}
	return false
}

func (f *keyFilter) add(h uint64) {
	if f.has(h) {
		return
	}
	n := len(f.layers)
	if n == 0 || f.layers[n-1].count >= f.layers[n-1].capacity {
		capacity := filterMinCapacity
		if n > 0 {
			capacity = 2 * f.layers[n-1].capacity
		}
		f.layers = append(f.layers, newFilterLayer(capacity))
		n++
	}
	f.layers[n-1].add(h)
}

// build replaces the filter with one layer sized for hashes.
func (f *keyFilter) build(hashes []uint64) {
	f.layers = nil
	if len(hashes) == 0 {
		return
	}
	l := newFilterLayer(len(hashes) + len(hashes)/4)
	for _, h := range hashes {
		if !l.has(h) {
			l.add(h)
		}
	}
	f.layers = []*filterLayer{l}
}

func (f *keyFilter) reset() { f.layers = nil }

func (f *keyFilter) bytes() int64 {
	var n int64
	for _, l := range f.layers {
		n += int64(len(l.words)) * 8
	}
	return n
}

// filterHash hashes a key for the shard filters.
func (s *LockFreeStore) filterHash(key string) uint64 {
	return maphash.String(s.filterSeed, key)
}

func (s *LockFreeStore) filterHashBytes(key []byte) uint64 {
	return maphash.Bytes(s.filterSeed, key)
}
