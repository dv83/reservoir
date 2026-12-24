package store

// seqChunkMax is the most elements one chunk of a seq holds.
const seqChunkMax = 512

// seq is an indexed sequence stored as a ring of small ring-buffer chunks.
// Push and pop at either end are O(1); access, insert and remove at index i
// cost a walk over the chunks from the nearer end plus a shift inside one
// chunk — about a microsecond in a list of a million elements, where a flat
// array would move half of it. Lists use it for their elements, and a
// replicated list for its live elements in list order, because a concurrent
// push from another node lands in the middle of a long list.
type seq[T any] struct {
	chunks ring[*ring[T]]
	count  int
}

func (s *seq[T]) len() int { return s.count }

// locate returns the chunk holding index i and the offset inside it. For
// i == len it returns the position just past the last element.
func (s *seq[T]) locate(i int) (ci, off int) {
	nc := s.chunks.len()
	if i <= s.count/2 {
		for ci = 0; ci < nc; ci++ {
			n := s.chunks.at(ci).len()
			if i < n {
				return ci, i
			}
			i -= n
		}
	}
	rem := s.count - i
	for ci = nc - 1; ci > 0; ci-- {
		n := s.chunks.at(ci).len()
		if rem <= n {
			return ci, n - rem
		}
		rem -= n
	}
	return 0, s.chunks.at(0).len() - rem
}

func (s *seq[T]) at(i int) T {
	if c := s.chunks.at(0); i < c.len() {
		return c.at(i)
	}
	ci, off := s.locate(i)
	return s.chunks.at(ci).at(off)
}

func (s *seq[T]) set(i int, v T) {
	ci, off := s.locate(i)
	s.chunks.at(ci).set(off, v)
}

// endChunk makes a chunk to extend the seq at an end. A seq that already
// filled a chunk gets the next one at full size, sparing it the regrowth.
func (s *seq[T]) endChunk() *ring[T] {
	if s.chunks.len() == 0 {
		return &ring[T]{}
	}
	return &ring[T]{data: make([]T, seqChunkMax)}
}

// pushBack and pushFront add at an end; popBack and popFront remove from one.
func (s *seq[T]) pushBack(v T) {
	if nc := s.chunks.len(); nc > 0 {
		if c := s.chunks.at(nc - 1); c.len() < seqChunkMax {
			c.pushBack(v)
			s.count++
			return
		}
	}
	c := s.endChunk()
	c.pushBack(v)
	s.chunks.pushBack(c)
	s.count++
}

func (s *seq[T]) pushFront(v T) {
	if s.chunks.len() > 0 {
		if c := s.chunks.at(0); c.len() < seqChunkMax {
			c.pushFront(v)
			s.count++
			return
		}
	}
	c := s.endChunk()
	c.pushFront(v)
	s.chunks.pushFront(c)
	s.count++
}

func (s *seq[T]) popBack() T {
	c := s.chunks.at(s.chunks.len() - 1)
	v := c.popBack()
	if c.len() == 0 {
		s.chunks.popBack()
	}
	s.count--
	return v
}

func (s *seq[T]) popFront() T {
	c := s.chunks.at(0)
	v := c.popFront()
	if c.len() == 0 {
		s.chunks.popFront()
	}
	s.count--
	return v
}

// insertAt places v at index i (0 = front, len = back).
func (s *seq[T]) insertAt(i int, v T) {
	if i == s.count {
		s.pushBack(v)
		return
	}
	if i == 0 {
		s.pushFront(v)
		return
	}
	if s.chunks.len() == 0 {
		s.chunks.insertAt(0, &ring[T]{})
	}
	ci, off := s.locate(i)
	s.insertIn(ci, off, v)
}

// insertIn places v at offset off of chunk ci, making room if it is full.
func (s *seq[T]) insertIn(ci, off int, v T) {
	c := s.chunks.at(ci)
	if n := c.len(); n >= seqChunkMax {
		switch {
		case off == n && ci == s.chunks.len()-1: // growing at the back
			c, off = &ring[T]{}, 0
			s.chunks.insertAt(ci+1, c)
		case off == 0 && ci == 0: // growing at the front
			c = &ring[T]{}
			s.chunks.insertAt(0, c)
		default: // split in two
			half := n / 2
			upper := &ring[T]{}
			for j := half; j < n; j++ {
				upper.insertAt(upper.len(), c.at(j))
			}
			for c.len() > half {
				c.removeAt(c.len() - 1)
			}
			s.chunks.insertAt(ci+1, upper)
			if off > half {
				c, off = upper, off-half
			}
		}
	}
	c.insertAt(off, v)
	s.count++
}

// removeAt removes and returns the element at index i.
func (s *seq[T]) removeAt(i int) T {
	if i == 0 {
		return s.popFront()
	}
	if i == s.count-1 {
		return s.popBack()
	}
	ci, off := s.locate(i)
	return s.removeIn(ci, off)
}

func (s *seq[T]) removeIn(ci, off int) T {
	c := s.chunks.at(ci)
	v := c.at(off)
	c.removeAt(off)
	s.count--
	if c.len() == 0 {
		s.chunks.removeAt(ci)
		return v
	}
	// Keep chunks from staying tiny after many removals: fold a small one
	// into a neighbor when both fit comfortably.
	if c.len() < seqChunkMax/4 {
		if ci+1 < s.chunks.len() {
			if next := s.chunks.at(ci + 1); c.len()+next.len() <= seqChunkMax/2 {
				for j := 0; j < next.len(); j++ {
					c.insertAt(c.len(), next.at(j))
				}
				s.chunks.removeAt(ci + 1)
				return v
			}
		}
		if ci > 0 {
			if prev := s.chunks.at(ci - 1); c.len()+prev.len() <= seqChunkMax/2 {
				for j := 0; j < c.len(); j++ {
					prev.insertAt(prev.len(), c.at(j))
				}
				s.chunks.removeAt(ci)
			}
		}
	}
	return v
}

// appendRange appends the n elements starting at index start to dst.
func (s *seq[T]) appendRange(dst []T, start, n int) []T {
	if n <= 0 {
		return dst
	}
	ci, off := s.locate(start)
	for ; n > 0 && ci < s.chunks.len(); ci, off = ci+1, 0 {
		c := s.chunks.at(ci)
		for ; off < c.len() && n > 0; off, n = off+1, n-1 {
			dst = append(dst, c.at(off))
		}
	}
	return dst
}

// search returns the smallest index i for which after(at(i)) is true, or len
// if there is none, together with where that index is. The elements must be
// ordered so that after is false for a prefix and true for the rest.
func (s *seq[T]) search(after func(T) bool) (i, ci, off int) {
	nc := s.chunks.len()
	// First chunk whose last element satisfies after: the answer is in it.
	lo, hi := 0, nc
	for lo < hi {
		mid := (lo + hi) / 2
		c := s.chunks.at(mid)
		if after(c.at(c.len() - 1)) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo == nc {
		if nc == 0 {
			return 0, 0, 0
		}
		return s.count, nc - 1, s.chunks.at(nc - 1).len()
	}
	c := s.chunks.at(lo)
	l, h := 0, c.len()-1
	for l < h {
		mid := (l + h) / 2
		if after(c.at(mid)) {
			h = mid
		} else {
			l = mid + 1
		}
	}
	// Global index: count the elements before chunk lo from the nearer end.
	if lo <= nc/2 {
		for j := 0; j < lo; j++ {
			i += s.chunks.at(j).len()
		}
	} else {
		i = s.count
		for j := nc - 1; j >= lo; j-- {
			i -= s.chunks.at(j).len()
		}
	}
	return i + l, lo, l
}

// fill replaces the contents with items.
func (s *seq[T]) fill(items []T) {
	s.chunks.reset(nil)
	s.count = len(items)
	for start := 0; start < len(items); start += seqChunkMax {
		end := start + seqChunkMax
		if end > len(items) {
			end = len(items)
		}
		c := &ring[T]{}
		c.reset(append([]T(nil), items[start:end]...))
		s.chunks.insertAt(s.chunks.len(), c)
	}
}
