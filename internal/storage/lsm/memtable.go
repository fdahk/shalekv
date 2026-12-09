package lsm

import "sync"

// memTable is a mutable, ordered write buffer. Writers are serialized by the
// DB write mutex; the RWMutex here protects readers from concurrent inserts.
// An iterator holds the read lock until Close, so a long scan of the active
// memtable delays the next rotation.
type memTable struct {
	mu        sync.RWMutex
	sk        *skiplist
	walNumber uint64
}

func newMemTable(walNumber uint64) *memTable {
	return &memTable{sk: newSkiplist(), walNumber: walNumber}
}

func (m *memTable) put(ik, value []byte) {
	m.mu.Lock()
	m.sk.put(ik, value)
	m.mu.Unlock()
}

// get returns the first entry >= lookup. The caller decides whether the
// returned entry is visible and whether it is a tombstone.
func (m *memTable) get(lookup []byte) ([]byte, []byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := m.sk.seek(lookup)
	if n == nil {
		return nil, nil, false
	}
	return n.key, n.value, true
}

func (m *memTable) size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sk.size
}

func (m *memTable) count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sk.count
}

func (m *memTable) newIterator() *memTableIterator {
	m.mu.RLock()
	return &memTableIterator{m: m, it: newSkiplistIterator(m.sk)}
}

type memTableIterator struct {
	m      *memTable
	it     *skiplistIterator
	closed bool
}

func (it *memTableIterator) Valid() bool   { return it.it.Valid() }
func (it *memTableIterator) Seek(k []byte) { it.it.Seek(k) }
func (it *memTableIterator) Next()         { it.it.Next() }
func (it *memTableIterator) Key() []byte   { return it.it.Key() }
func (it *memTableIterator) Value() []byte { return it.it.Value() }
func (it *memTableIterator) Err() error    { return nil }

func (it *memTableIterator) Close() error {
	if !it.closed {
		it.closed = true
		it.m.mu.RUnlock()
	}
	return nil
}
