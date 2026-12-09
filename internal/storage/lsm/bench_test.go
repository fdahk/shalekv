package lsm

import (
	"bytes"
	"fmt"
	"testing"
)

func benchOptions(b *testing.B) Options {
	b.Helper()
	return Options{
		Dir:                 b.TempDir(),
		MemTableSize:        4 << 20,
		BlockSize:           4 << 10,
		BloomBitsPerKey:     10,
		BlockCacheSize:      16 << 20,
		L0CompactionTrigger: 4,
		LevelBaseSize:       16 << 20,
		LevelMultiplier:     10,
		MaxLevels:           7,
		TargetFileSize:      2 << 20,
		SyncMode:            SyncNever,
	}
}

func BenchmarkPut(b *testing.B) {
	db, err := Open(benchOptions(b))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	value := bytes.Repeat([]byte("v"), 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k%08d", i)), value); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	db, err := Open(benchOptions(b))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	value := bytes.Repeat([]byte("v"), 100)
	const n = 10000
	for i := 0; i < n; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k%08d", i)), value); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get([]byte(fmt.Sprintf("k%08d", i%n))); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkScan1000(b *testing.B) {
	db, err := Open(benchOptions(b))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	value := bytes.Repeat([]byte("v"), 100)
	const n = 10000
	for i := 0; i < n; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k%08d", i)), value); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it, err := db.Scan([]byte("k00000000"), []byte("k00001000"))
		if err != nil {
			b.Fatal(err)
		}
		count := 0
		for ; it.Valid(); it.Next() {
			count++
		}
		it.Close()
		if count != 1000 {
			b.Fatalf("scan count = %d", count)
		}
	}
}
