package lsm

import (
	"container/heap"
	"fmt"
)

// mergeIter merges several sorted internal iterators. Duplicate keys may be
// emitted; the user iterator and compaction grouping handle that.
type mergeIter struct {
	iters []InternalIterator
	heap  iterHeap
	err   error
}

type iterHeap []InternalIterator

func (h iterHeap) Len() int { return len(h) }
func (h iterHeap) Less(i, j int) bool {
	return compareInternal(h[i].Key(), h[j].Key()) < 0
}
func (h iterHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *iterHeap) Push(x any)   { *h = append(*h, x.(InternalIterator)) }
func (h *iterHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

func newMergeIter(iters []InternalIterator) *mergeIter {
	m := &mergeIter{iters: iters}
	m.heap = make(iterHeap, 0, len(iters))
	for _, it := range iters {
		if it.Valid() {
			m.heap = append(m.heap, it)
		}
	}
	heap.Init(&m.heap)
	return m
}

func (m *mergeIter) Seek(key []byte) {
	m.err = nil
	m.heap = m.heap[:0]
	for _, it := range m.iters {
		it.Seek(key)
		if it.Valid() {
			m.heap = append(m.heap, it)
		} else if err := it.Err(); err != nil {
			m.err = err
		}
	}
	heap.Init(&m.heap)
}

func (m *mergeIter) Next() {
	if len(m.heap) == 0 {
		return
	}
	it := heap.Pop(&m.heap).(InternalIterator)
	it.Next()
	if it.Valid() {
		heap.Push(&m.heap, it)
	} else if err := it.Err(); err != nil {
		m.err = err
	}
}

func (m *mergeIter) Valid() bool {
	return len(m.heap) > 0
}

func (m *mergeIter) Key() []byte {
	if len(m.heap) == 0 {
		return nil
	}
	return m.heap[0].Key()
}

func (m *mergeIter) Value() []byte {
	if len(m.heap) == 0 {
		return nil
	}
	return m.heap[0].Value()
}

func (m *mergeIter) Err() error {
	if m.err != nil {
		return m.err
	}
	for _, it := range m.iters {
		if err := it.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (m *mergeIter) Close() error {
	var first error
	for _, it := range m.iters {
		if err := it.Close(); err != nil && first == nil {
			first = err
		}
	}
	if first == nil && m.err != nil {
		first = m.err
	}
	return first
}

func wrapErr(context string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", context, err)
}
