package lsm

import (
	"bytes"
	"time"
)

// InternalIterator yields internal keys in ascending order.
type InternalIterator interface {
	Valid() bool
	Seek(key []byte)
	Next()
	Key() []byte
	Value() []byte
	Err() error
	Close() error
}

// Iterator yields user-visible keys and values. It skips tombstones and
// expired entries, and presents only versions visible at the iterator's
// snapshot sequence.
type Iterator struct {
	iter    InternalIterator
	seq     uint64
	start   []byte
	end     []byte
	key     []byte
	value   []byte
	valid   bool
	closed  bool
	release func()
}

func newUserIterator(iter InternalIterator, seq uint64, start, end []byte, release func()) *Iterator {
	it := &Iterator{
		iter:    iter,
		seq:     seq,
		start:   cloneBytes(start),
		end:     cloneBytes(end),
		release: release,
	}
	if it.start == nil {
		it.start = []byte{}
	}
	it.iter.Seek(lookupInternalKey(it.start, seq))
	it.advance()
	return it
}

func (it *Iterator) Valid() bool { return it.valid && !it.closed }

func (it *Iterator) Key() []byte {
	if !it.Valid() {
		return nil
	}
	return it.key
}

func (it *Iterator) Value() []byte {
	if !it.Valid() {
		return nil
	}
	return it.value
}

func (it *Iterator) Next() {
	if !it.Valid() {
		return
	}
	it.advance()
}

func (it *Iterator) Seek(key []byte) {
	if it.closed {
		return
	}
	it.start = cloneBytes(key)
	if it.start == nil {
		it.start = []byte{}
	}
	it.iter.Seek(lookupInternalKey(it.start, it.seq))
	it.advance()
}

func (it *Iterator) advance() {
	it.valid = false
	it.key = nil
	it.value = nil
	for it.iter.Valid() {
		uk := userKey(it.iter.Key())
		if bytes.Compare(uk, it.start) < 0 {
			it.iter.Seek(lookupInternalKey(it.start, it.seq))
			if it.iter.Valid() && bytes.Compare(userKey(it.iter.Key()), it.start) < 0 {
				it.iter.Next()
			}
			continue
		}
		if it.end != nil && bytes.Compare(uk, it.end) >= 0 {
			return
		}

		var chosenValue []byte
		var chosenKind byte
		found := false
		for it.iter.Valid() && bytes.Equal(userKey(it.iter.Key()), uk) {
			ik := it.iter.Key()
			if seqNum(ik) <= it.seq {
				chosenValue = it.iter.Value()
				chosenKind = kindOf(ik)
				found = true
				break
			}
			it.iter.Next()
		}
		if !found {
			it.skipUserKey(uk)
			continue
		}
		it.skipUserKey(uk)
		if chosenKind == kindDelete {
			continue
		}
		if chosenKind == kindPutTTL && isExpired(chosenKind, chosenValue, time.Now().UnixNano()) {
			continue
		}
		it.key = uk
		it.value, _ = decodeKindValue(chosenKind, chosenValue)
		it.valid = true
		return
	}
}

func (it *Iterator) skipUserKey(uk []byte) {
	for it.iter.Valid() && bytes.Equal(userKey(it.iter.Key()), uk) {
		it.iter.Next()
	}
}

func (it *Iterator) Error() error {
	if it.iter != nil {
		return it.iter.Err()
	}
	return nil
}

func (it *Iterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
	it.valid = false
	err := it.iter.Close()
	if it.release != nil {
		it.release()
		it.release = nil
	}
	return err
}
