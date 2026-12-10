package lsm

import "sync"

// memTable 是可写的有序写缓冲。写线程由 DB 的写互斥锁串行化，这里的
// RWMutex 只保护读者不受并发插入影响。迭代器会一直持有读锁直到 Close，
// 因此对活跃 memtable 的长扫描会推迟下一次 rotation。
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

// get 返回第一个 >= lookup 的条目。调用方负责判断该条目是否可见、
// 以及它是不是墓碑。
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
