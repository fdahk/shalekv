package lsm

import (
	"bytes"
	"fmt"
	"testing"
)

// TestDecodeBlockToReuse 验证复用 entries 缓冲不会残留旧数据，且结果与一次性
// 分配一致。
func TestDecodeBlockToReuse(t *testing.T) {
	entries := []kvEntry{
		{key: makeInternalKey([]byte("k1"), 1, kindPut), value: []byte("v1")},
		{key: makeInternalKey([]byte("k2"), 2, kindPut), value: []byte("v2")},
	}
	block := encodeBlock(entries)
	want, err := decodeBlock(block)
	if err != nil {
		t.Fatal(err)
	}

	buf := make([]kvEntry, 0, 16)
	buf = append(buf, kvEntry{key: []byte("garbage"), value: []byte("x")})
	got, err := decodeBlockTo(buf[:0], block)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("entries = %d, want %d", len(got), len(want))
	}
	for i := range got {
		if !bytes.Equal(got[i].key, want[i].key) || !bytes.Equal(got[i].value, want[i].value) {
			t.Fatalf("entry %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	// 容量不足时必须扩容并返回正确结果。
	small := make([]kvEntry, 0, 1)
	got2, err := decodeBlockTo(small, block)
	if err != nil {
		t.Fatal(err)
	}
	if len(got2) != len(want) {
		t.Fatalf("grow entries = %d, want %d", len(got2), len(want))
	}
}

// BenchmarkGetPointAllocs 测点查热路径分配。数据先 Flush 到 SST，避免 memtable
// 命中；block cache 设 8MiB，尽量让后续 Get 走缓存，只观察解码/返回拷贝。
func BenchmarkGetPointAllocs(b *testing.B) {
	opts := Options{
		Dir:            b.TempDir(),
		MemTableSize:   4 << 20,
		BlockCacheSize: 8 << 20,
		SyncMode:       SyncNever,
	}
	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	const keys = 10000
	keySet := make([][]byte, keys)
	value := bytes.Repeat([]byte("v"), 100)
	for i := range keySet {
		keySet[i] = fmt.Appendf(nil, "read:%08d", i)
		if err := db.Put(keySet[i], value); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	if err := db.Compact(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get(keySet[i%keys]); err != nil {
			b.Fatal(err)
		}
	}
}
