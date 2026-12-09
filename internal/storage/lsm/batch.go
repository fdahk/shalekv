package lsm

import (
	"encoding/binary"
	"fmt"
	"time"
)

type batchOp struct {
	kind     byte
	key      []byte
	value    []byte
	expireAt int64
}

func (op batchOp) rawValue() []byte {
	return encodeKindValue(op.kind, op.value, op.expireAt)
}

// Batch is an atomic group of writes.
type Batch struct {
	ops []batchOp
}

// Put adds an insert/overwrite to the batch.
func (b *Batch) Put(key, value []byte) {
	b.ops = append(b.ops, batchOp{kind: kindPut, key: cloneBytes(key), value: cloneBytes(value)})
}

// Delete adds a tombstone to the batch.
func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, batchOp{kind: kindDelete, key: cloneBytes(key)})
}

// PutWithTTL adds an insert that expires after ttl.
func (b *Batch) PutWithTTL(key, value []byte, ttl time.Duration) {
	b.ops = append(b.ops, batchOp{
		kind:     kindPutTTL,
		key:      cloneBytes(key),
		value:    cloneBytes(value),
		expireAt: time.Now().Add(ttl).UnixNano(),
	})
}

// Len returns the number of operations in the batch.
func (b *Batch) Len() int {
	return len(b.ops)
}

func appendU32(dst []byte, v uint32) []byte {
	return binary.BigEndian.AppendUint32(dst, v)
}

// encodeBatch serializes a batch. Sequence numbers are implicit: the first op
// gets baseSeq, the next baseSeq+1, and so on.
func encodeBatch(baseSeq uint64, ops []batchOp) []byte {
	size := 12
	for _, op := range ops {
		size += 1 + 8 + len(op.key) + len(op.rawValue())
	}
	out := make([]byte, 0, size)
	out = binary.BigEndian.AppendUint64(out, baseSeq)
	out = appendU32(out, uint32(len(ops)))
	for _, op := range ops {
		raw := op.rawValue()
		out = append(out, op.kind)
		out = appendU32(out, uint32(len(op.key)))
		out = appendU32(out, uint32(len(raw)))
		out = append(out, op.key...)
		out = append(out, raw...)
	}
	return out
}

func decodeBatch(payload []byte) (uint64, []batchOp, error) {
	if len(payload) < 12 {
		return 0, nil, fmt.Errorf("%w: short batch header", ErrCorruption)
	}
	seq := binary.BigEndian.Uint64(payload[:8])
	count := binary.BigEndian.Uint32(payload[8:12])
	payload = payload[12:]
	// Each op needs at least 9 bytes of header. Reject absurd counts before
	// allocating, so a corrupt WAL cannot trigger a huge allocation.
	if uint64(count) > uint64(len(payload))/9 {
		return 0, nil, fmt.Errorf("%w: batch count exceeds payload", ErrCorruption)
	}
	ops := make([]batchOp, 0, count)
	for i := uint32(0); i < count; i++ {
		if len(payload) < 9 {
			return 0, nil, fmt.Errorf("%w: short batch op", ErrCorruption)
		}
		kind := payload[0]
		keyLen := binary.BigEndian.Uint32(payload[1:5])
		valLen := binary.BigEndian.Uint32(payload[5:9])
		payload = payload[9:]
		if uint64(len(payload)) < uint64(keyLen)+uint64(valLen) {
			return 0, nil, fmt.Errorf("%w: truncated batch op", ErrCorruption)
		}
		if kind != kindPut && kind != kindDelete && kind != kindPutTTL {
			return 0, nil, fmt.Errorf("%w: unknown batch kind %d", ErrCorruption, kind)
		}
		key := cloneBytes(payload[:keyLen])
		raw := payload[keyLen : keyLen+valLen]
		payload = payload[keyLen+valLen:]
		value, expireAt := decodeKindValue(kind, raw)
		ops = append(ops, batchOp{
			kind:     kind,
			key:      key,
			value:    cloneBytes(value),
			expireAt: expireAt,
		})
	}
	if len(payload) != 0 {
		return 0, nil, fmt.Errorf("%w: trailing batch bytes", ErrCorruption)
	}
	return seq, ops, nil
}
