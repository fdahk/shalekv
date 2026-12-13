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

// TestEncodeBlockToReuse 验证 block 编码缓冲复用的正确性。
func TestEncodeBlockToReuse(t *testing.T) {
	entries := []kvEntry{
		{key: makeInternalKey([]byte("a"), 1, kindPut), value: []byte("1")},
		{key: makeInternalKey([]byte("b"), 2, kindPut), value: []byte("2")},
	}
	want := encodeBlock(entries)

	buf := make([]byte, 0, 256)
	buf = append(buf, 'x', 'y')
	got := encodeBlockTo(buf[:0], entries)
	if !bytes.Equal(got, want) {
		t.Fatalf("encodeBlockTo reuse = %x, want %x", got, want)
	}

	small := make([]byte, 0, 1)
	got2 := encodeBlockTo(small, entries)
	if !bytes.Equal(got2, want) {
		t.Fatalf("encodeBlockTo grow = %x, want %x", got2, want)
	}
}

func benchBlockEntries() []kvEntry {
	entries := make([]kvEntry, 32)
	for i := range entries {
		entries[i] = kvEntry{
			key:   makeInternalKey(fmt.Appendf(nil, "key:%04d", i), uint64(i+1), kindPut),
			value: bytes.Repeat([]byte("v"), 100),
		}
	}
	return entries
}

// BenchmarkEncodeBlockAlloc 是原路径：每个 block 分配一块新缓冲。
func BenchmarkEncodeBlockAlloc(b *testing.B) {
	entries := benchBlockEntries()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if len(encodeBlock(entries)) == 0 {
			b.Fatal("empty block")
		}
	}
}

// BenchmarkEncodeBlockReuse 是 tableWriter 路径：复用同一块缓冲。
func BenchmarkEncodeBlockReuse(b *testing.B) {
	entries := benchBlockEntries()
	buf := make([]byte, 0, 4096)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = encodeBlockTo(buf[:0], entries)
		if len(buf) == 0 {
			b.Fatal("empty block")
		}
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
