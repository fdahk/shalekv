package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// TestCASBatchAtomic 验证条件写与额外操作在同一个 WAL batch 中提交：
// 匹配时两个 key 一起可见，不匹配时两个 key 都不变；正常关闭与崩溃恢复
// 都不能出现“只写了一半”的中间态。
func TestCASBatchAtomic(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)

	if err := db.Put([]byte("counter"), []byte("10")); err != nil {
		t.Fatal(err)
	}
	extra := &Batch{}
	extra.Put([]byte("result"), []byte("ok"))
	ok, err := db.CASBatch([]byte("counter"), []byte("10"), []byte("9"), extra)
	if err != nil || !ok {
		t.Fatalf("CASBatch = %v, %v", ok, err)
	}
	if v, err := db.Get([]byte("counter")); err != nil || string(v) != "9" {
		t.Fatalf("counter = %q, %v", v, err)
	}
	if v, err := db.Get([]byte("result")); err != nil || string(v) != "ok" {
		t.Fatalf("result = %q, %v", v, err)
	}

	// 不匹配时不能写入任何 key。
	extra2 := &Batch{}
	extra2.Put([]byte("result2"), []byte("should-not-exist"))
	ok, err = db.CASBatch([]byte("counter"), []byte("10"), []byte("8"), extra2)
	if err != nil || ok {
		t.Fatalf("mismatch CASBatch = %v, %v", ok, err)
	}
	if _, err := db.Get([]byte("result2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("result2 after mismatch = %v, want ErrNotFound", err)
	}

	// expected=nil 表示 key 必须不存在。
	extra3 := &Batch{}
	extra3.Put([]byte("created-result"), []byte("new"))
	ok, err = db.CASBatch([]byte("absent"), nil, []byte("v"), extra3)
	if err != nil || !ok {
		t.Fatalf("create CASBatch = %v, %v", ok, err)
	}
	if v, err := db.Get([]byte("created-result")); err != nil || string(v) != "new" {
		t.Fatalf("created-result = %q, %v", v, err)
	}

	// 模拟崩溃（不 flush memtable），重开后整条 batch 仍应原子恢复。
	if err := db.Put([]byte("counter2"), []byte("5")); err != nil {
		t.Fatal(err)
	}
	extra4 := &Batch{}
	extra4.Put([]byte("result4"), []byte("ok4"))
	ok, err = db.CASBatch([]byte("counter2"), []byte("5"), []byte("4"), extra4)
	if err != nil || !ok {
		t.Fatalf("crash CASBatch = %v, %v", ok, err)
	}
	db.crashCloseForTest()

	db = mustOpen(t, opts)
	defer db.Close()
	if v, err := db.Get([]byte("counter2")); err != nil || string(v) != "4" {
		t.Fatalf("counter2 after crash = %q, %v", v, err)
	}
	if v, err := db.Get([]byte("result4")); err != nil || string(v) != "ok4" {
		t.Fatalf("result4 after crash = %q, %v", v, err)
	}
}

// TestCASBatchConcurrent 验证同一条件只有一个并发赢家：只有赢家的额外 key
// 会被写入。这个测试能抓住“条件写成功但额外操作没落盘”“多个赢家同时改
// 同一个条件 key”等错误。
func TestCASBatchConcurrent(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	if err := db.Put([]byte("counter"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	const workers = 32
	var wins atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			resultKey := []byte(fmt.Sprintf("result:%02d", id))
			extra := &Batch{}
			extra.Put(resultKey, []byte("ok"))
			ok, err := db.CASBatch([]byte("counter"), []byte("1"), []byte("0"), extra)
			if err != nil {
				errs <- err
				return
			}
			if ok {
				wins.Add(1)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := wins.Load(); got != 1 {
		t.Fatalf("winners = %d, want exactly 1", got)
	}
	if v, err := db.Get([]byte("counter")); err != nil || !bytes.Equal(v, []byte("0")) {
		t.Fatalf("counter = %q, %v", v, err)
	}

	// 只有一个 result key 存在；其余都必须不存在。
	found := 0
	for i := 0; i < workers; i++ {
		key := []byte(fmt.Sprintf("result:%02d", i))
		_, err := db.Get(key)
		switch {
		case err == nil:
			found++
		case errors.Is(err, ErrNotFound):
		default:
			t.Fatalf("Get %s: %v", key, err)
		}
	}
	if found != 1 {
		t.Fatalf("result keys found = %d, want 1", found)
	}
}
