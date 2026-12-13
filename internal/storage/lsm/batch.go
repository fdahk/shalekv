package lsm

import (
	"encoding/binary"
	"fmt"
	"sync"
	"time"
)

// batchBufferPool 复用 WAL batch 编码缓冲，降低 Put 热路径的堆分配。
//
// 坑点：只有 WAL append 是同步写，payload 在 append 返回后才能放回池；
// 如果以后把 WAL 改成异步队列/后台 flush，payload 可能仍被队列引用，
// 那时必须改成“引用计数/拷贝”，不能直接复用。
var batchBufferPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 256)
		return &buf
	},
}

// maxPooledBatchBuffer 限制回池缓冲的最大容量，避免一次超大 batch
// 把大块内存长期留在 sync.Pool 里。
const maxPooledBatchBuffer = 1 << 20

type batchOp struct {
	kind     byte
	key      []byte
	value    []byte
	expireAt int64
}

func (op batchOp) rawValue() []byte {
	return encodeKindValue(op.kind, op.value, op.expireAt)
}

// Batch 是一组原子写入。
type Batch struct {
	ops []batchOp
}

// Put 向 batch 追加一条插入/覆盖写。
func (b *Batch) Put(key, value []byte) {
	b.ops = append(b.ops, batchOp{kind: kindPut, key: cloneBytes(key), value: cloneBytes(value)})
}

// Delete 向 batch 追加一条墓碑。
func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, batchOp{kind: kindDelete, key: cloneBytes(key)})
}

// PutWithTTL 向 batch 追加一条带 TTL 的插入。
func (b *Batch) PutWithTTL(key, value []byte, ttl time.Duration) {
	b.ops = append(b.ops, batchOp{
		kind:     kindPutTTL,
		key:      cloneBytes(key),
		value:    cloneBytes(value),
		expireAt: time.Now().Add(ttl).UnixNano(),
	})
}

// Len 返回 batch 中的操作数。
func (b *Batch) Len() int {
	return len(b.ops)
}

func appendU32(dst []byte, v uint32) []byte {
	return binary.BigEndian.AppendUint32(dst, v)
}

// encodeBatch 序列化一个 batch。序列号是隐式的：第一条 op 用 baseSeq，
// 第二条用 baseSeq+1，依此类推。
func encodeBatch(baseSeq uint64, ops []batchOp) []byte {
	return encodeBatchTo(nil, baseSeq, ops)
}

// encodeBatchTo 把 batch 编码到 dst 中，容量足够时复用 dst。
// 编码逻辑与 encodeBatch 完全一致，区别只是是否分配新缓冲。
func encodeBatchTo(dst []byte, baseSeq uint64, ops []batchOp) []byte {
	size := 12
	for _, op := range ops {
		size += 1 + 8 + len(op.key) + len(op.rawValue())
	}
	if cap(dst) < size {
		dst = make([]byte, 0, size)
	} else {
		dst = dst[:0]
	}
	out := dst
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
	// 每条 op 至少有 9 字节头。先拒绝不可能的条数再分配内存，
	// 避免损坏的 WAL 触发巨额分配。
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
