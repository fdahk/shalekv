package lsm

import (
	"container/list"
	"sync"
)

type blockKey struct {
	fileNum uint64
	offset  int64
}

type cacheEntry struct {
	key  blockKey
	data []byte
}

type blockCache struct {
	mu     sync.Mutex
	cap    int64
	used   int64
	ll     *list.List
	items  map[blockKey]*list.Element
	hits   uint64
	misses uint64
}

func newBlockCache(capacity int64) *blockCache {
	return &blockCache{
		cap:   capacity,
		ll:    list.New(),
		items: make(map[blockKey]*list.Element),
	}
}

func (c *blockCache) get(fileNum uint64, offset int64) ([]byte, bool) {
	if c == nil || c.cap <= 0 {
		return nil, false
	}
	key := blockKey{fileNum: fileNum, offset: offset}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.hits++
		c.ll.MoveToFront(el)
		return el.Value.(*cacheEntry).data, true
	}
	c.misses++
	return nil, false
}

func (c *blockCache) put(fileNum uint64, offset int64, data []byte) {
	if c == nil || c.cap <= 0 || int64(len(data)) > c.cap {
		return
	}
	key := blockKey{fileNum: fileNum, offset: offset}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		entry := el.Value.(*cacheEntry)
		c.used += int64(len(data)) - int64(len(entry.data))
		entry.data = data
		c.ll.MoveToFront(el)
	} else {
		el := c.ll.PushFront(&cacheEntry{key: key, data: data})
		c.items[key] = el
		c.used += int64(len(data))
	}
	for c.used > c.cap {
		el := c.ll.Back()
		if el == nil {
			break
		}
		entry := el.Value.(*cacheEntry)
		c.ll.Remove(el)
		delete(c.items, entry.key)
		c.used -= int64(len(entry.data))
	}
}

func (c *blockCache) stats() (hits, misses uint64) {
	if c == nil {
		return 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses
}
