package lsm

import (
	"bytes"
	"encoding/binary"
)

// internal key 由 user key 加 8 字节 trailer 组成：
//
//	(sequence << 8) | kind
//
// 排序规则是 user key 升序、trailer 降序，因此同一个 key 的最新版本会排在
// 最前面：seek 第一次遇到的就是最新版本。
const (
	kindDelete byte = 0
	kindPut    byte = 1
	kindPutTTL byte = 2

	// kindSeek 是构造查找 key 时使用的 kind。它必须大于等于所有真实 kind，
	// 这样快照序列号上的所有条目（包括 TTL put）都会排在查找 key 之后，
	// 保证 seek 能看见它们。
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

// compareInternal 按 user key 升序、序列号降序比较。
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
