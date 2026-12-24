package store

// Deque is a list's elements: a double-ended queue with O(1) operations at
// both ends and cheap insert/remove at any index (see seq).
type Deque struct {
	items       seq[string]
	contentSize int64 // total string content size, for O(1) memory tracking
}

// dequeSlotBytes is the accounted cost of one element beyond its bytes: its
// string header and its share of the chunks' spare capacity. It depends only
// on the element count, so a list decoded from disk is accounted exactly as
// the one that was encoded.
const (
	dequeSlotBytes = 24
	dequeBaseBytes = 160 // the deque, its chunk ring and first chunk
)

// NewDeque creates a new empty deque
func NewDeque() *Deque {
	return &Deque{}
}

// NewDequeWithElements creates a deque initialized with elements
func NewDequeWithElements(elements []string) *Deque {
	d := &Deque{}
	d.items.fill(elements)
	for _, elem := range elements {
		d.contentSize += int64(len(elem))
	}
	return d
}

// Len returns the number of elements
func (d *Deque) Len() int {
	return d.items.len()
}

// PushFront adds elements to the front (left) of the deque
// Returns the new length
func (d *Deque) PushFront(elements ...string) int {
	for i := len(elements) - 1; i >= 0; i-- {
		d.items.pushFront(elements[i])
		d.contentSize += int64(len(elements[i]))
	}
	return d.items.len()
}

// PushBack adds elements to the back (right) of the deque
// Returns the new length
func (d *Deque) PushBack(elements ...string) int {
	for _, elem := range elements {
		d.items.pushBack(elem)
		d.contentSize += int64(len(elem))
	}
	return d.items.len()
}

// PopFront removes and returns elements from the front
func (d *Deque) PopFront(n int) []string {
	if n <= 0 || d.items.len() == 0 {
		return nil
	}
	if n > d.items.len() {
		n = d.items.len()
	}
	result := make([]string, n)
	for i := range result {
		result[i] = d.items.popFront()
		d.contentSize -= int64(len(result[i]))
	}
	return result
}

// PopBack removes and returns elements from the back
func (d *Deque) PopBack(n int) []string {
	if n <= 0 || d.items.len() == 0 {
		return nil
	}
	if n > d.items.len() {
		n = d.items.len()
	}
	result := make([]string, n)
	for i := range result {
		result[i] = d.items.popBack()
		d.contentSize -= int64(len(result[i]))
	}
	return result
}

// Get returns the element at index (0-based from front)
func (d *Deque) Get(index int) (string, bool) {
	if index < 0 || index >= d.items.len() {
		return "", false
	}
	return d.items.at(index), true
}

// Set sets the element at index
func (d *Deque) Set(index int, value string) bool {
	if index < 0 || index >= d.items.len() {
		return false
	}
	d.contentSize += int64(len(value)) - int64(len(d.items.at(index)))
	d.items.set(index, value)
	return true
}

// InsertAt places value at index (0 = front, Len = back). An out-of-range
// index is clamped to the nearer end.
func (d *Deque) InsertAt(index int, value string) {
	if index < 0 {
		index = 0
	}
	if index > d.items.len() {
		index = d.items.len()
	}
	d.items.insertAt(index, value)
	d.contentSize += int64(len(value))
}

// RemoveAt removes the element at index.
func (d *Deque) RemoveAt(index int) bool {
	if index < 0 || index >= d.items.len() {
		return false
	}
	d.contentSize -= int64(len(d.items.removeAt(index)))
	return true
}

// Range returns elements from start to stop (inclusive, supports negative indices)
func (d *Deque) Range(start, stop int) []string {
	n := d.items.len()
	if n == 0 {
		return []string{}
	}

	// Normalize negative indices
	if start < 0 {
		start = n + start
	}
	if stop < 0 {
		stop = n + stop
	}

	// Clamp to valid range
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop {
		return []string{}
	}
	return d.items.appendRange(make([]string, 0, stop-start+1), start, stop-start+1)
}

// ToSlice returns all elements as a slice
func (d *Deque) ToSlice() []string {
	return d.Range(0, d.items.len()-1)
}

// reset replaces the contents with elements.
func (d *Deque) reset(elements []string) {
	d.items.fill(elements)
	d.contentSize = 0
	for _, elem := range elements {
		d.contentSize += int64(len(elem))
	}
}

// Remove removes count occurrences of element
// count > 0: remove from head to tail
// count < 0: remove from tail to head
// count = 0: remove all occurrences
func (d *Deque) Remove(count int, element string) int {
	all := d.ToSlice()
	limit := len(all)
	if count > 0 {
		limit = count
	} else if count < 0 {
		limit = -count
	}
	drop := make([]bool, len(all))
	removed := 0
	if count >= 0 {
		for i := 0; i < len(all) && removed < limit; i++ {
			if all[i] == element {
				drop[i] = true
				removed++
			}
		}
	} else {
		for i := len(all) - 1; i >= 0 && removed < limit; i-- {
			if all[i] == element {
				drop[i] = true
				removed++
			}
		}
	}
	if removed == 0 {
		return 0
	}
	keep := make([]string, 0, len(all)-removed)
	for i, v := range all {
		if !drop[i] {
			keep = append(keep, v)
		}
	}
	d.reset(keep)
	return removed
}

// Trim keeps only elements from start to stop (inclusive)
func (d *Deque) Trim(start, stop int) {
	n := d.items.len()
	if n == 0 {
		return
	}

	// Normalize negative indices
	if start < 0 {
		start = n + start
	}
	if stop < 0 {
		stop = n + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop {
		d.Clear()
		return
	}
	// Drop the tail run, then the head run, each from its own end.
	d.PopBack(n - 1 - stop)
	d.PopFront(start)
}

// Contains checks if element exists in deque
func (d *Deque) Contains(element string) bool {
	for ci := 0; ci < d.items.chunks.len(); ci++ {
		c := d.items.chunks.at(ci)
		for i := 0; i < c.len(); i++ {
			if c.at(i) == element {
				return true
			}
		}
	}
	return false
}

// Clear removes all elements
func (d *Deque) Clear() {
	d.items.fill(nil)
	d.contentSize = 0
}

// MemoryUsage returns approximate memory usage in bytes (O(1) with cached content size)
func (d *Deque) MemoryUsage() int64 {
	return dequeBaseBytes + int64(d.items.len())*dequeSlotBytes + d.contentSize
}
