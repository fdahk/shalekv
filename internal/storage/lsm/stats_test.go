package lsm

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

// TestStatsReadAmplification 验证用户点查会累计 SST 探测、block 读与 Bloom 统计。
// 注意：这里只断言“有增量”，不断言具体倍数——读放大依赖 Bloom 误判、block
// 大小和 key 分布，写死数字会让测试变脆。
func TestStatsReadAmplification(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	const keys = 200
	value := bytes.Repeat([]byte("v"), 64)
	for i := 0; i < keys; i++ {
		key := []byte(fmt.Sprintf("key:%03d", i))
		if err := db.Put(key, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	before := db.Stats()
	for i := 0; i < keys; i++ {
		key := []byte(fmt.Sprintf("key:%03d", i))
		if _, err := db.Get(key); err != nil {
			t.Fatalf("Get %s: %v", key, err)
		}
	}
	// 再查一批不存在的 key，迫使 Bloom 过滤器给出否定判断。
	const missing = 500
	for i := 0; i < missing; i++ {
		key := []byte(fmt.Sprintf("missing:%03d", i))
		if _, err := db.Get(key); err != ErrNotFound {
			t.Fatalf("Get %s = %v, want ErrNotFound", key, err)
		}
	}

	s := db.Stats()
	if got := s.GetCalls - before.GetCalls; got != keys+missing {
		t.Fatalf("GetCalls delta = %d, want %d", got, keys+missing)
	}
	if s.SSTProbes <= before.SSTProbes {
		t.Fatal("SSTProbes did not increase")
	}
	if s.SSTReads <= before.SSTReads {
		t.Fatal("SSTReads did not increase for existing keys")
	}
	if s.BlockReads <= before.BlockReads {
		t.Fatal("BlockReads did not increase")
	}
	if s.BloomChecks <= before.BloomChecks {
		t.Fatal("BloomChecks did not increase")
	}
	if s.BloomNegatives == before.BloomNegatives {
		t.Fatal("BloomNegatives did not increase for missing keys")
	}
	if s.ReadAmp <= 0 {
		t.Fatalf("ReadAmp = %v, want > 0", s.ReadAmp)
	}

	// 快照读也必须计入用户读，否则读放大会被快照路径钻空子。
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if _, err := snap.Get([]byte("key:000")); err != nil {
		t.Fatal(err)
	}
	afterSnap := db.Stats()
	if afterSnap.GetCalls != s.GetCalls+1 {
		t.Fatalf("snapshot GetCalls delta = %d, want 1", afterSnap.GetCalls-s.GetCalls)
	}
}

// TestStatsWriteAmplification 验证逻辑字节、WAL 字节、SST 字节与 flush 停顿。
// 逻辑字节只算用户 key+value，因此可以和 WAL/SST 物理字节直接相除得到写放大。
func TestStatsWriteAmplification(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	key := bytes.Repeat([]byte("k"), 16)
	value := bytes.Repeat([]byte("v"), 64)
	const writes = 100
	for i := 0; i < writes; i++ {
		if err := db.Put(key, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	// Compact 可能没有可合并的层，因此不断言 Compactions > 0，只验证不报错。
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}

	s := db.Stats()
	wantLogical := uint64((len(key) + len(value)) * writes)
	if s.LogicalWriteBytes != wantLogical {
		t.Fatalf("LogicalWriteBytes = %d, want %d", s.LogicalWriteBytes, wantLogical)
	}
	if s.WALBytes == 0 {
		t.Fatal("WALBytes = 0, want > 0")
	}
	if s.SSTWriteBytes == 0 {
		t.Fatal("SSTWriteBytes = 0, want > 0")
	}
	if s.WriteAmp < 1 {
		t.Fatalf("WriteAmp = %v, want >= 1", s.WriteAmp)
	}
	if s.Flushes == 0 {
		t.Fatal("Flushes = 0, want > 0")
	}
	if s.FlushNanos == 0 {
		t.Fatal("FlushNanos = 0, want > 0")
	}
	if s.MaxPauseNanos == 0 {
		t.Fatal("MaxPauseNanos = 0, want > 0")
	}
}

// TestStatsConcurrentRead 验证 Stats 可以与读写并发调用而不触发数据竞争。
// 这是埋点设计的一部分：统计读取不能拿 writeMu，否则监控会把写路径拖慢。
func TestStatsConcurrentRead(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := []byte(fmt.Sprintf("w%d", id))
			for i := 0; i < 200; i++ {
				if err := db.Put(key, bytes.Repeat([]byte("v"), 32)); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if _, err := db.Get(key); err != nil {
					t.Errorf("Get: %v", err)
					return
				}
				if i%20 == 0 {
					_ = db.Stats()
				}
			}
		}(w)
	}
	wg.Wait()
	_ = db.Stats()
}
