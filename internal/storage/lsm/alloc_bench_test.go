package lsm

import (
	"bytes"
	"fmt"
	"testing"
)

// TestEncodeBatchToReuse 验证复用缓冲不会残留旧数据，且结果与一次性分配一致。
func TestEncodeBatchToReuse(t *testing.T) {
	ops1 := []batchOp{{kind: kindPut, key: []byte("k1"), value: []byte("v1")}}
	ops2 := []batchOp{
		{kind: kindPut, key: []byte("k2"), value: []byte("v2")},
		{kind: kindDelete, key: []byte("k3")},
	}
	want1 := encodeBatch(7, ops1)
	want2 := encodeBatch(9, ops2)

	buf := make([]byte, 0, 1024)
	buf = append(buf, 'x', 'y', 'z') // 模拟池里带旧数据
	got1 := encodeBatchTo(buf[:0], 7, ops1)
	if !bytes.Equal(got1, want1) {
		t.Fatalf("encodeBatchTo reuse = %x, want %x", got1, want1)
	}
	got2 := encodeBatchTo(got1[:0], 9, ops2)
	if !bytes.Equal(got2, want2) {
		t.Fatalf("encodeBatchTo second use = %x, want %x", got2, want2)
	}

	// 容量不足时必须重新分配并返回正确结果。
	small := make([]byte, 0, 1)
	got3 := encodeBatchTo(small, 11, ops2)
	want3 := encodeBatch(11, ops2)
	if !bytes.Equal(got3, want3) {
		t.Fatalf("encodeBatchTo grow = %x, want %x", got3, want3)
	}
}

// BenchmarkPutPayloadAllocs 测 Put 热路径的分配。memtable 设得很大，
// 避免 flush/compaction 的分配混进来，只观察“每次写”的固定开销。
func BenchmarkPutPayloadAllocs(b *testing.B) {
	opts := Options{
		Dir:            b.TempDir(),
		MemTableSize:   1 << 30,
		BlockCacheSize: 1 << 20,
		SyncMode:       SyncNever,
	}
	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	const keys = 10000
	keySet := make([][]byte, keys)
	for i := range keySet {
		keySet[i] = fmt.Appendf(nil, "key:%08d", i)
	}
	value := make([]byte, 100)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Put(keySet[i%keys], value); err != nil {
			b.Fatal(err)
		}
	}
}
