package store

// ring is a growable ring buffer: O(1) push and pop at both ends, O(1) index
// access, and insert/remove at an index at the cost of shifting the shorter
// side. It is the chunk of a seq, and the seq's list of chunks.
type ring[T any] struct {
	data  []T
	head  int
	count int
}

func (r *ring[T]) len() int { return r.count }

func (r *ring[T]) slot(i int) int {
	i += r.head
	if n := len(r.data); i >= n {
		i -= n
	}
	return i
}

func (r *ring[T]) pushBack(v T) {
	if r.count == len(r.data) {
		r.grow()
	}
	r.data[r.slot(r.count)] = v
	r.count++
}

func (r *ring[T]) pushFront(v T) {
	if r.count == len(r.data) {
		r.grow()
	}
	if r.head == 0 {
		r.head = len(r.data)
	}
	r.head--
	r.data[r.head] = v
	r.count++
}

func (r *ring[T]) popBack() T {
	var zero T
	i := r.slot(r.count - 1)
	v := r.data[i]
	r.data[i] = zero
	r.count--
	return v
}

func (r *ring[T]) popFront() T {
	var zero T
	v := r.data[r.head]
	r.data[r.head] = zero
	if r.head++; r.head == len(r.data) {
		r.head = 0
	}
	r.count--
	return v
}

func (r *ring[T]) at(i int) T { return r.data[r.slot(i)] }

func (r *ring[T]) set(i int, v T) { r.data[r.slot(i)] = v }

func (r *ring[T]) reset(items []T) {
	r.data, r.head, r.count = items, 0, len(items)
}

func (r *ring[T]) grow() {
	n := len(r.data) * 2
	if n == 0 {
		n = 8
	}
	data := make([]T, n)
	for i := 0; i < r.count; i++ {
		data[i] = r.at(i)
	}
	r.data, r.head = data, 0
}

// insertAt places v at index i (0 = front, len = back), shifting whichever
// side is shorter. It returns how many elements were shifted.
func (r *ring[T]) insertAt(i int, v T) int {
	if r.count == len(r.data) {
		r.grow()
	}
	n := len(r.data)
	shifted := 0
	if i < r.count-i {
		r.head = (r.head - 1 + n) % n
		for j := 0; j < i; j++ {
			r.data[r.slot(j)] = r.data[r.slot(j+1)]
		}
		shifted = i
	} else {
		for j := r.count; j > i; j-- {
			r.data[r.slot(j)] = r.data[r.slot(j-1)]
		}
		shifted = r.count - i
	}
	r.data[r.slot(i)] = v
	r.count++
	return shifted
}

// removeAt removes the element at index i, shifting the shorter side, and
// returns how many elements were shifted.
func (r *ring[T]) removeAt(i int) int {
	var zero T
	n := len(r.data)
	shifted := 0
	if i < r.count-1-i {
		for j := i; j > 0; j-- {
			r.data[r.slot(j)] = r.data[r.slot(j-1)]
		}
		r.data[r.head] = zero
		r.head = (r.head + 1) % n
		shifted = i
	} else {
		for j := i; j < r.count-1; j++ {
			r.data[r.slot(j)] = r.data[r.slot(j+1)]
		}
		r.data[r.slot(r.count-1)] = zero
		shifted = r.count - 1 - i
	}
	r.count--
	return shifted
}
