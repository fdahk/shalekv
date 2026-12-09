package lsm

import (
	"math/rand"
	"time"
)

const skipListMaxHeight = 20

type skipNode struct {
	key   []byte
	value []byte
	next  []*skipNode
}

type skiplist struct {
	head   *skipNode
	height int
	rnd    *rand.Rand
	size   int64
	count  int
}

func newSkiplist() *skiplist {
	return &skiplist{
		head:   &skipNode{next: make([]*skipNode, skipListMaxHeight)},
		height: 1,
		rnd:    rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (s *skiplist) randomHeight() int {
	h := 1
	for h < skipListMaxHeight && s.rnd.Intn(4) == 0 {
		h++
	}
	return h
}

func (s *skiplist) put(key, value []byte) {
	prev := make([]*skipNode, skipListMaxHeight)
	x := s.head
	for i := s.height - 1; i >= 0; i-- {
		for x.next[i] != nil && compareInternal(x.next[i].key, key) < 0 {
			x = x.next[i]
		}
		prev[i] = x
	}

	next := x.next[0]
	if next != nil && compareInternal(next.key, key) == 0 {
		s.size += int64(len(value) - len(next.value))
		next.value = value
		return
	}

	h := s.randomHeight()
	if h > s.height {
		for i := s.height; i < h; i++ {
			prev[i] = s.head
		}
		s.height = h
	}

	n := &skipNode{key: key, value: value, next: make([]*skipNode, h)}
	for i := 0; i < h; i++ {
		n.next[i] = prev[i].next[i]
		prev[i].next[i] = n
	}
	s.size += int64(len(key) + len(value) + 64 + 8*h)
	s.count++
}

func (s *skiplist) seek(key []byte) *skipNode {
	x := s.head
	for i := s.height - 1; i >= 0; i-- {
		for x.next[i] != nil && compareInternal(x.next[i].key, key) < 0 {
			x = x.next[i]
		}
	}
	return x.next[0]
}

type skiplistIterator struct {
	list *skiplist
	node *skipNode
}

func newSkiplistIterator(list *skiplist) *skiplistIterator {
	return &skiplistIterator{list: list, node: list.head.next[0]}
}

func (it *skiplistIterator) Valid() bool {
	return it.node != nil
}

func (it *skiplistIterator) Seek(key []byte) {
	it.node = it.list.seek(key)
}

func (it *skiplistIterator) Next() {
	if it.node != nil {
		it.node = it.node.next[0]
	}
}

func (it *skiplistIterator) Key() []byte {
	if it.node == nil {
		return nil
	}
	return it.node.key
}

func (it *skiplistIterator) Value() []byte {
	if it.node == nil {
		return nil
	}
	return it.node.value
}
