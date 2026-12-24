package store

import "sync/atomic"

// Memory accounting model (fix-memory-accounting). Accounted memory is meant
// to approximate the Go heap the stored data occupies, not just payload
// bytes: with payload-only accounting a node full of small keys used five
// times its --max-memory. The constants below are calibrated by
// TestAccountedMemoryTracksHeap, which measures the heap per data type and
// requires accounted/heap within [0.75, 1.35]; re-measure them if a Go
// release changes map or allocator layout enough to fail it.
const (
	// keyOverhead is what a key costs beyond its key and value bytes: the
	// shard map slot (key header, value pointer, control byte, at the map's
	// load factor) and the StoredValue header. It is applied where usage is
	// read (usedMemory), not in each write's delta.
	keyOverhead = 144

	// Per-element costs beyond the element's bytes: the member string's
	// header and its slot in the container's map.
	setElemOverhead   = 48 // map[string]struct{} entry
	hashFieldOverhead = 56 // map[string]string entry

	// Per-entry costs of the CRDT maps beyond key bytes and stamp.
	setStampOverhead  = 44 // map[string]hlcStamp entry
	hashStampOverhead = 40 // map[string]hashField entry

	// rgaElemOverhead is a CRDT list element: the rgaElem allocation, its
	// map[hlcStamp]*rgaElem entry and its slot in the order index. The value
	// bytes are counted by the deque. rgaListOverhead is the list's own CRDT
	// state.
	rgaElemOverhead = 164
	rgaListOverhead = 280
)

// allocClasses are the Go allocator's small size classes.
var allocClasses = [...]int64{8, 16, 24, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224, 240, 256,
	288, 320, 352, 384, 416, 448, 480, 512, 576, 640, 704, 768, 896, 1024, 1152, 1280, 1408, 1536, 1792, 2048,
	2304, 2688, 3072, 3200, 3456, 4096, 4864, 5120, 5376, 6144, 6528, 6784, 6912, 8192, 9472, 9728, 10240,
	10880, 12288, 13568, 14336, 16384, 18432, 19072, 20480, 21760, 24576, 27264, 28672, 32768}

// allocSize returns the heap bytes an allocation of n bytes occupies: n
// rounded up to its size class, or to whole 8 KiB pages above the classes.
func allocSize(n int64) int64 {
	if n <= 0 {
		return 0
	}
	if n > 32768 {
		return (n + 8191) &^ 8191
	}
	lo, hi := 0, len(allocClasses)-1
	for lo < hi {
		mid := (lo + hi) / 2
		if allocClasses[mid] < n {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return allocClasses[lo]
}

// stringMem is the accounted size of a string key: its key and value
// allocations (the per-key overhead is added by usedMemory).
func stringMem(key, value string) int64 {
	return allocSize(int64(len(key))) + allocSize(int64(len(value)))
}

// mapMem estimates a small Go map of n entries of entryBytes each (key plus
// value): the header plus groups of eight slots with their control word.
func mapMem(n int, entryBytes int64) int64 {
	if n == 0 {
		return 48
	}
	groups := int64(n+6) / 7 // about 7 of 8 slots used
	return 48 + groups*(8+8*entryBytes)
}

// usedMemory is the memory the store's data occupies, the figure the memory
// limit, the tiering budget and usage reporting share.
func (s *LockFreeStore) usedMemory() int64 {
	if s.engine != nil {
		return s.cacheUsage() // LSM mode: only cached entries are in RAM
	}
	return atomic.LoadInt64(&s.totalMemory) + atomic.LoadInt64(&s.totalKeys)*keyOverhead
}
