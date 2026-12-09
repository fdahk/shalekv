package lsm

import (
	"bytes"
	"encoding/binary"
)

// Internal keys are user keys followed by an 8-byte trailer:
//
//	(sequence << 8) | kind
//
// They sort by user key ascending, then by trailer descending. That means the
// newest version of a key is the first version a seek finds.
const (
	kindDelete byte = 0
	kindPut    byte = 1
	kindPutTTL byte = 2

	// kindSeek is the kind used to build a lookup key. It must be greater than
	// or equal to every real kind so that every entry at the snapshot sequence
	// (including TTL puts) sorts after the lookup key and is visible to a seek.
	kindSeek byte = 0xff
)

func makeInternalKey(user []byte, seq uint64, kind byte) []byte {
	ik := make([]byte, len(user)+8)
	copy(ik, user)
	binary.BigEndian.PutUint64(ik[len(user):], seq<<8|uint64(kind))
	return ik
}

func userKey(ik []byte) []byte {
	return ik[:len(ik)-8]
}

func trailer(ik []byte) uint64 {
	return binary.BigEndian.Uint64(ik[len(ik)-8:])
}

func seqNum(ik []byte) uint64 {
	return trailer(ik) >> 8
}

func kindOf(ik []byte) byte {
	return byte(trailer(ik))
}

// compareInternal orders by user key ascending and sequence descending.
func compareInternal(a, b []byte) int {
	if c := bytes.Compare(userKey(a), userKey(b)); c != 0 {
		return c
	}
	ta, tb := trailer(a), trailer(b)
	switch {
	case ta > tb:
		return -1
	case ta < tb:
		return 1
	default:
		return 0
	}
}

func lookupInternalKey(user []byte, seq uint64) []byte {
	return makeInternalKey(user, seq, kindSeek)
}

func encodeKindValue(kind byte, value []byte, expireAt int64) []byte {
	if kind != kindPutTTL {
		return value
	}
	raw := make([]byte, 8+len(value))
	binary.BigEndian.PutUint64(raw[:8], uint64(expireAt))
	copy(raw[8:], value)
	return raw
}

func decodeKindValue(kind byte, raw []byte) (value []byte, expireAt int64) {
	if kind != kindPutTTL {
		return raw, 0
	}
	if len(raw) < 8 {
		return nil, 0
	}
	return raw[8:], int64(binary.BigEndian.Uint64(raw[:8]))
}

func isExpired(kind byte, raw []byte, now int64) bool {
	if kind != kindPutTTL || len(raw) < 8 {
		return false
	}
	return int64(binary.BigEndian.Uint64(raw[:8])) <= now
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
