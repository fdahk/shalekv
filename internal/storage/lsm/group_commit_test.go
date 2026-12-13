package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestGroupCommitSyncAlwaysConcurrent 验证多个并发写共享 fsync 时仍然满足：
//   - 每个 Put 返回前，自己的 WAL 记录已经被 group 覆盖；
//   - 小 memtable 触发 WAL 轮转时，等待旧 WAL 的 ticket 不会被丢；
//   - Close 后重开，所有已确认写入都能恢复。
func TestGroupCommitSyncAlwaysConcurrent(t *testing.T) {
	opts := testOptions(t)
	opts.SyncMode = SyncAlways
	// 故意把 memtable 调小，让 400 次写跨多个 WAL，覆盖轮转与 group 的交互。
	opts.MemTableSize = 8 << 10
	db := mustOpen(t, opts)

	const workers = 8
	const perWorker = 50
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := []byte(fmt.Sprintf("group:%02d:%03d", id, i))
				value := []byte(fmt.Sprintf("v:%02d:%03d", id, i))
				if err := db.Put(key, value); err != nil {
					errs <- fmt.Errorf("worker %d put %s: %w", id, key, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := db.BackgroundError(); err != nil {
		t.Fatalf("background error: %v", err)
	}

	verify := func(db *DB) {
		t.Helper()
		for w := 0; w < workers; w++ {
			for i := 0; i < perWorker; i++ {
				key := []byte(fmt.Sprintf("group:%02d:%03d", w, i))
				want := []byte(fmt.Sprintf("v:%02d:%03d", w, i))
				got, err := db.Get(key)
				if err != nil {
					t.Fatalf("Get %s: %v", key, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("Get %s = %q, want %q", key, got, want)
				}
			}
		}
	}
	verify(db)

	// Close 会 flush + sync；重开后验证的是 WAL/SST 上的持久化结果。
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = mustOpen(t, opts)
	defer db.Close()
	verify(db)
}

// TestGroupCommitWindow 验证等待窗口只是“多等一会儿再 fsync”，不会改变
// 持久化语义：窗口内到达的写会被合并，但每个 Put 返回时自己的 offset
// 仍然必须被 synced 覆盖。
func TestGroupCommitWindow(t *testing.T) {
	opts := testOptions(t)
	opts.SyncMode = SyncAlways
	opts.GroupCommitWindow = 2 * time.Millisecond
	opts.MemTableSize = 8 << 10
	db := mustOpen(t, opts)

	const workers = 4
	const perWorker = 20
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := []byte(fmt.Sprintf("window:%02d:%02d", id, i))
				value := []byte(fmt.Sprintf("v:%02d:%02d", id, i))
				if err := db.Put(key, value); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	verify := func(db *DB) {
		t.Helper()
		for w := 0; w < workers; w++ {
			for i := 0; i < perWorker; i++ {
				key := []byte(fmt.Sprintf("window:%02d:%02d", w, i))
				want := []byte(fmt.Sprintf("v:%02d:%02d", w, i))
				got, err := db.Get(key)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("Get %s = %q, %v", key, got, err)
				}
			}
		}
	}
	verify(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = mustOpen(t, opts)
	defer db.Close()
	verify(db)
}

// TestGroupCommitStats 观察 sync 请求与实际 fsync 次数的比例。
// 不做“窗口一定更优”的强断言：这只取决于调度，测试应稳定；
// 具体性能结论由 benchmark/报告给出。
func TestGroupCommitStats(t *testing.T) {
	for _, window := range []time.Duration{0, 500 * time.Microsecond} {
		t.Run(fmt.Sprintf("window=%v", window), func(t *testing.T) {
			opts := testOptions(t)
			opts.SyncMode = SyncAlways
			opts.GroupCommitWindow = window
			opts.MemTableSize = 1 << 20
			db := mustOpen(t, opts)
			defer db.Close()

			const workers = 8
			const perWorker = 50
			var wg sync.WaitGroup
			errs := make(chan error, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for i := 0; i < perWorker; i++ {
						key := []byte(fmt.Sprintf("sync-stats:%02d:%03d", id, i))
						if err := db.Put(key, []byte("v")); err != nil {
							errs <- err
							return
						}
					}
				}(w)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}

			s := db.Stats()
			t.Logf("sync_requests=%d fsync_batches=%d avg_batch=%.2f",
				s.SyncRequests, s.FsyncBatches, s.AvgSyncBatch)
			if s.SyncRequests == 0 || s.FsyncBatches == 0 {
				t.Fatalf("sync stats empty: requests=%d batches=%d", s.SyncRequests, s.FsyncBatches)
			}
			if s.SyncRequests < s.FsyncBatches {
				t.Fatalf("requests=%d < batches=%d", s.SyncRequests, s.FsyncBatches)
			}
			if s.AvgSyncBatch < 1 {
				t.Fatalf("avg_batch=%.2f, want >=1", s.AvgSyncBatch)
			}
		})
	}
}

// TestWALGroupSyncWaiter 验证等待者语义：
//   - 多个等待者只由一个 leader fsync，但每个等待者都返回成功；
//   - 已经被 synced 覆盖的 offset，即使 WAL 已关闭也返回成功；
//   - 未覆盖的 offset 在关闭后返回 ErrClosed。
func TestWALGroupSyncWaiter(t *testing.T) {
	w, err := createWAL(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}

	offsets := make([]uint64, 16)
	for i := range offsets {
		off, err := w.append([]byte(fmt.Sprintf("payload-%02d", i)))
		if err != nil {
			t.Fatal(err)
		}
		offsets[i] = off
	}

	var wg sync.WaitGroup
	errs := make(chan error, len(offsets))
	for _, off := range offsets {
		wg.Add(1)
		go func(off uint64) {
			defer wg.Done()
			if err := w.syncTo(off); err != nil {
				errs <- err
			}
		}(off)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("syncTo: %v", err)
	}

	last := offsets[len(offsets)-1]
	if err := w.close(); err != nil {
		t.Fatal(err)
	}
	if err := w.syncTo(last); err != nil {
		t.Fatalf("syncTo(synced) after close = %v, want nil", err)
	}
	if err := w.syncTo(last + 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("syncTo(unsynced) after close = %v, want ErrClosed", err)
	}
}
