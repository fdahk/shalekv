package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func testOptions(t *testing.T) Options {
	t.Helper()
	return Options{
		Dir:                 t.TempDir(),
		MemTableSize:        4 << 10,
		BlockSize:           512,
		BloomBitsPerKey:     10,
		BlockCacheSize:      1 << 20,
		L0CompactionTrigger: 2,
		LevelBaseSize:       8 << 10,
		LevelMultiplier:     4,
		MaxLevels:           4,
		TargetFileSize:      4 << 10,
		SyncMode:            SyncNever,
	}
}

func mustOpen(t *testing.T, opts Options) *DB {
	t.Helper()
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

// crashCloseForTest simulates a crash: it stops background work, flushes the
// WAL to the OS, and closes files without flushing the memtable.
func (db *DB) crashCloseForTest() {
	if db.closed.Swap(true) {
		return
	}
	close(db.closeCh)
	db.flushCond.Broadcast()
	db.wg.Wait()
	db.writeMu.Lock()
	if db.wal != nil {
		_ = db.wal.sync()
		_ = db.wal.close()
	}
	db.writeMu.Unlock()
	db.tableMu.Lock()
	for _, t := range db.tables {
		_ = t.close()
	}
	db.tables = nil
	db.tableMu.Unlock()
	unlockDir(db.lockFile)
	db.lockFile = nil
}

func TestPutGetDelete(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	v, err := db.Get([]byte("a"))
	if err != nil || string(v) != "1" {
		t.Fatalf("Get(a) = %q, %v", v, err)
	}

	if err := db.Put([]byte("a"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	v, err = db.Get([]byte("a"))
	if err != nil || string(v) != "2" {
		t.Fatalf("Get(a) after overwrite = %q, %v", v, err)
	}

	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(a) after delete: %v", err)
	}
}

func TestBatchAndScan(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	b := &Batch{}
	b.Put([]byte("a"), []byte("1"))
	b.Put([]byte("b"), []byte("2"))
	b.Put([]byte("c"), []byte("3"))
	if err := db.Write(b); err != nil {
		t.Fatal(err)
	}

	b2 := &Batch{}
	b2.Delete([]byte("b"))
	b2.Put([]byte("c"), []byte("30"))
	b2.Put([]byte("d"), []byte("4"))
	if err := db.Write(b2); err != nil {
		t.Fatal(err)
	}

	it, err := db.Scan([]byte("a"), []byte("z"))
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	var got []string
	for ; it.Valid(); it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	want := []string{"a=1", "c=30", "d=4"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("scan = %v, want %v", got, want)
	}
}

func TestIteratorBoundsAndSeek(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("k%02d", i)
		if err := db.Put([]byte(key), []byte(key)); err != nil {
			t.Fatal(err)
		}
	}
	it, err := db.NewIterator([]byte("k10"), []byte("k20"))
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	var got []string
	for ; it.Valid(); it.Next() {
		got = append(got, string(it.Key()))
	}
	if len(got) != 10 || got[0] != "k10" || got[9] != "k19" {
		t.Fatalf("range = %v", got)
	}

	it2, err := db.NewIterator(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer it2.Close()
	it2.Seek([]byte("k30"))
	if !it2.Valid() || string(it2.Key()) != "k30" {
		t.Fatalf("seek = %q, valid=%v", it2.Key(), it2.Valid())
	}
}

func TestReopenRecovery(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("k%03d", i)
		val := strings.Repeat("v", 40) + fmt.Sprintf("-%03d", i)
		if err := db.Put([]byte(key), []byte(val)); err != nil {
			t.Fatal(err)
		}
	}
	db.crashCloseForTest()

	db2 := mustOpen(t, opts)
	defer db2.Close()
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("k%03d", i)
		want := strings.Repeat("v", 40) + fmt.Sprintf("-%03d", i)
		v, err := db2.Get([]byte(key))
		if err != nil || string(v) != want {
			t.Fatalf("after reopen Get(%s) = %q, %v", key, v, err)
		}
	}
}

func TestFlushAndCompaction(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	const keys = 80
	const rounds = 8
	for round := 0; round < rounds; round++ {
		for i := 0; i < keys; i++ {
			key := fmt.Sprintf("k%03d", i)
			val := fmt.Sprintf("r%d-%03d", round, i)
			if err := db.Put([]byte(key), []byte(val)); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatalf("Flush round %d: %v", round, err)
		}
	}
	if err := db.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	for i := 0; i < keys; i++ {
		key := fmt.Sprintf("k%03d", i)
		want := fmt.Sprintf("r%d-%03d", rounds-1, i)
		v, err := db.Get([]byte(key))
		if err != nil || string(v) != want {
			t.Fatalf("Get(%s) = %q, %v; want %q", key, v, err, want)
		}
	}
	stats := db.Stats()
	var files int
	for _, level := range stats.Levels {
		files += level.Files
	}
	if files == 0 {
		t.Fatalf("expected SSTables after flush/compaction")
	}
}

func TestSnapshotIsolation(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	key := []byte("snap")
	if err := db.Put(key, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	if err := db.Put(key, []byte("v2")); err != nil {
		t.Fatal(err)
	}
	v, err := snap.Get(key)
	if err != nil || string(v) != "v1" {
		t.Fatalf("snapshot Get = %q, %v", v, err)
	}
	v, err = db.Get(key)
	if err != nil || string(v) != "v2" {
		t.Fatalf("db Get = %q, %v", v, err)
	}

	if err := db.Delete(key); err != nil {
		t.Fatal(err)
	}
	v, err = snap.Get(key)
	if err != nil || string(v) != "v1" {
		t.Fatalf("snapshot Get after delete = %q, %v", v, err)
	}

	it, err := snap.NewIterator(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !it.Valid() || string(it.Key()) != "snap" || string(it.Value()) != "v1" {
		t.Fatalf("snapshot iterator = %q=%q, valid=%v", it.Key(), it.Value(), it.Valid())
	}
	it.Close()

	// Compaction must not remove versions the snapshot still needs.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	v, err = snap.Get(key)
	if err != nil || string(v) != "v1" {
		t.Fatalf("snapshot Get after compaction = %q, %v", v, err)
	}

	snap.Close()
	if _, err := db.Get(key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("db Get after delete = %v", err)
	}
}

func TestTTLAndCAS(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	key := []byte("ttl")
	if err := db.PutWithTTL(key, []byte("v"), 40*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get(key); err != nil || string(v) != "v" {
		t.Fatalf("Get fresh TTL = %q, %v", v, err)
	}
	time.Sleep(80 * time.Millisecond)
	if _, err := db.Get(key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get expired TTL = %v", err)
	}

	if err := db.Put(key, []byte("a")); err != nil {
		t.Fatal(err)
	}
	ok, err := db.CAS(key, []byte("a"), []byte("b"))
	if err != nil || !ok {
		t.Fatalf("CAS match = %v, %v", ok, err)
	}
	ok, err = db.CAS(key, []byte("a"), []byte("c"))
	if err != nil || ok {
		t.Fatalf("CAS mismatch = %v, %v", ok, err)
	}
	if v, _ := db.Get(key); string(v) != "b" {
		t.Fatalf("value after CAS = %q", v)
	}

	ok, err = db.CAS(key, nil, []byte("d"))
	if err != nil || ok {
		t.Fatalf("CAS expected absent on present key = %v, %v", ok, err)
	}
	if err := db.Delete(key); err != nil {
		t.Fatal(err)
	}
	ok, err = db.CAS(key, nil, []byte("e"))
	if err != nil || !ok {
		t.Fatalf("CAS expected absent = %v, %v", ok, err)
	}
	if v, _ := db.Get(key); string(v) != "e" {
		t.Fatalf("value after absent CAS = %q", v)
	}
}

func TestConcurrentReadersWriters(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	const writers = 6
	const perWriter = 150
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				key := fmt.Sprintf("k%02d-%03d", w, i)
				if err := db.Put([]byte(key), []byte("v")); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				_, _ = db.Get([]byte("k00-000"))
			}
		}()
	}
	wg.Wait()

	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			key := fmt.Sprintf("k%02d-%03d", w, i)
			if v, err := db.Get([]byte(key)); err != nil || string(v) != "v" {
				t.Fatalf("Get(%s) = %q, %v", key, v, err)
			}
		}
	}
}

func TestWALTornTail(t *testing.T) {
	dir := t.TempDir()
	w, err := createWAL(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	payload := encodeBatch(1, []batchOp{{kind: kindPut, key: []byte("a"), value: []byte("1")}})
	if err := w.append(payload); err != nil {
		t.Fatal(err)
	}
	if err := w.sync(); err != nil {
		t.Fatal(err)
	}
	path := walPath(dir, 1)
	if err := w.close(); err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0xde, 0xad, 0xbe, 0xef, 0x00, 0x00, 0x10}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	payloads, err := readWALPayloads(path)
	if err != nil {
		t.Fatalf("replay torn WAL: %v", err)
	}
	if len(payloads) != 1 {
		t.Fatalf("payload count = %d, want 1", len(payloads))
	}
}

func TestBloomFilter(t *testing.T) {
	var hashes []uint64
	for i := 0; i < 1000; i++ {
		hashes = append(hashes, bloomHash([]byte(fmt.Sprintf("key-%04d", i))))
	}
	b := newBloomFilter(hashes, 10)
	for i := 0; i < 1000; i++ {
		if !b.mayContain([]byte(fmt.Sprintf("key-%04d", i))) {
			t.Fatalf("false negative for key-%04d", i)
		}
	}
	falsePositives := 0
	for i := 0; i < 10000; i++ {
		if b.mayContain([]byte(fmt.Sprintf("miss-%04d", i))) {
			falsePositives++
		}
	}
	if falsePositives > 500 {
		t.Fatalf("false positive rate too high: %d/10000", falsePositives)
	}

	decoded, err := decodeBloom(b.encode())
	if err != nil {
		t.Fatal(err)
	}
	if !decoded.mayContain([]byte("key-0500")) {
		t.Fatal("decoded bloom lost a key")
	}
}

func TestSSTableRoundTrip(t *testing.T) {
	dir := t.TempDir()
	opts := Options{BlockSize: 256, BloomBitsPerKey: 10}
	opts = opts.withDefaults()
	w, err := newTableWriter(dir, 1, opts)
	if err != nil {
		t.Fatal(err)
	}
	const n = 500
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("key-%04d", i))
		val := []byte(strings.Repeat("v", i%100+1))
		if err := w.add(makeInternalKey(key, uint64(i+1), kindPut), val); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := w.finish()
	if err != nil {
		t.Fatal(err)
	}
	cache := newBlockCache(1 << 20)
	tbl, err := openTable(dir, meta, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.close()

	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("key-%04d", i))
		ik, _, found, err := tbl.get(lookupInternalKey(key, uint64(i+1)), uint64(i+1))
		if err != nil || !found || !bytes.Equal(userKey(ik), key) {
			t.Fatalf("get %s: found=%v err=%v", key, found, err)
		}
	}
	if _, _, found, err := tbl.get(lookupInternalKey([]byte("missing"), 1000), 1000); err != nil || found {
		t.Fatalf("missing key: found=%v err=%v", found, err)
	}

	it := tbl.newIterator()
	defer it.Close()
	count := 0
	for it.Seek(makeInternalKey(nil, 0, kindDelete)); it.Valid(); it.Next() {
		count++
	}
	if count != n {
		t.Fatalf("iterator count = %d, want %d", count, n)
	}
}

func TestRandomizedModel(t *testing.T) {
	opts := testOptions(t)
	opts.MemTableSize = 2 << 10
	opts.L0CompactionTrigger = 2
	opts.LevelBaseSize = 4 << 10
	opts.LevelMultiplier = 3
	opts.TargetFileSize = 2 << 10

	db := mustOpen(t, opts)
	model := make(map[string]string)
	rng := rand.New(rand.NewSource(42))

	verify := func() {
		t.Helper()
		for k, want := range model {
			got, err := db.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%s): %v", k, err)
			}
			if string(got) != want {
				t.Fatalf("Get(%s) = %q, want %q", k, got, want)
			}
		}
		it, err := db.Scan(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer it.Close()
		seen := make(map[string]string)
		for ; it.Valid(); it.Next() {
			seen[string(it.Key())] = string(it.Value())
		}
		if len(seen) != len(model) {
			t.Fatalf("scan size = %d, model size = %d", len(seen), len(model))
		}
		for k, v := range model {
			if seen[k] != v {
				t.Fatalf("scan[%s] = %q, want %q", k, seen[k], v)
			}
		}
	}

	for i := 0; i < 3000; i++ {
		key := fmt.Sprintf("k%04d", rng.Intn(300))
		switch rng.Intn(10) {
		case 0, 1:
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatal(err)
			}
			delete(model, key)
		default:
			val := fmt.Sprintf("v-%d-%d", i, rng.Intn(1000))
			if err := db.Put([]byte(key), []byte(val)); err != nil {
				t.Fatal(err)
			}
			model[key] = val
		}
		if i%250 == 0 {
			verify()
		}
		if i%400 == 0 {
			if err := db.Flush(); err != nil {
				t.Fatalf("Flush at %d: %v", i, err)
			}
			if err := db.Compact(); err != nil {
				t.Fatalf("Compact at %d: %v", i, err)
			}
		}
		if i%1000 == 0 && i > 0 {
			if err := db.Close(); err != nil {
				t.Fatalf("Close at %d: %v", i, err)
			}
			db = mustOpen(t, opts)
		}
	}
	verify()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = mustOpen(t, opts)
	defer db.Close()
	verify()
}

func TestTombstoneCompaction(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	key := []byte("gone")
	if err := db.Put(key, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put(key, []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete(key); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get(key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after delete+compaction: %v", err)
	}
}

func TestScanSkipsExpired(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	if err := db.PutWithTTL([]byte("short"), []byte("1"), 30*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("long"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	it, err := db.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	var keys []string
	for ; it.Valid(); it.Next() {
		keys = append(keys, string(it.Key()))
	}
	if len(keys) != 1 || keys[0] != "long" {
		t.Fatalf("scan keys = %v", keys)
	}
}

func TestLargeValue(t *testing.T) {
	opts := testOptions(t)
	opts.MemTableSize = 1 << 10
	db := mustOpen(t, opts)
	defer db.Close()

	value := bytes.Repeat([]byte("x"), 1<<20)
	if err := db.Put([]byte("big"), value); err != nil {
		t.Fatal(err)
	}
	got, err := db.Get([]byte("big"))
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("large Get: len=%d err=%v", len(got), err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	got, err = db.Get([]byte("big"))
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("large Get after flush: len=%d err=%v", len(got), err)
	}
}

func TestSyncModes(t *testing.T) {
	for _, mode := range []SyncMode{SyncAlways, SyncInterval} {
		mode := mode
		t.Run(fmt.Sprintf("mode-%d", mode), func(t *testing.T) {
			opts := testOptions(t)
			opts.SyncMode = mode
			opts.SyncInterval = 10 * time.Millisecond
			db := mustOpen(t, opts)
			for i := 0; i < 50; i++ {
				key := fmt.Sprintf("k%02d", i)
				if err := db.Put([]byte(key), []byte(key)); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = mustOpen(t, opts)
			defer db.Close()
			for i := 0; i < 50; i++ {
				key := fmt.Sprintf("k%02d", i)
				if v, err := db.Get([]byte(key)); err != nil || string(v) != key {
					t.Fatalf("Get(%s) = %q, %v", key, v, err)
				}
			}
		})
	}
}

func TestDatabaseLock(t *testing.T) {
	opts := testOptions(t)
	db1 := mustOpen(t, opts)
	defer db1.Close()

	if _, err := Open(opts); !errors.Is(err, ErrLocked) {
		t.Fatalf("second Open = %v, want ErrLocked", err)
	}
}

func TestEdgeCases(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)

	if err := db.Put(nil, nil); err == nil {
		t.Fatal("Put with empty key should fail")
	}
	if _, err := db.Get(nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get empty key = %v", err)
	}
	if err := db.Write(&Batch{}); err != nil {
		t.Fatalf("empty Write = %v", err)
	}
	b := &Batch{}
	b.Delete([]byte("absent"))
	if err := db.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatalf("empty Flush = %v", err)
	}
	if err := db.Compact(); err != nil {
		t.Fatalf("empty Compact = %v", err)
	}

	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	snap.Close()
	snap.Close()

	it, err := db.Scan([]byte("z"), []byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	if it.Valid() {
		t.Fatal("reversed range should be empty")
	}
	it.Close()
	it.Close()

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
	if _, err := db.Get([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close = %v", err)
	}
}

func TestCorruptWALMidRecord(t *testing.T) {
	dir := t.TempDir()
	w, err := createWAL(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	p1 := encodeBatch(1, []batchOp{{kind: kindPut, key: []byte("a"), value: []byte("1")}})
	p2 := encodeBatch(2, []batchOp{{kind: kindPut, key: []byte("b"), value: []byte("2")}})
	if err := w.append(p1); err != nil {
		t.Fatal(err)
	}
	if err := w.append(p2); err != nil {
		t.Fatal(err)
	}
	if err := w.close(); err != nil {
		t.Fatal(err)
	}

	path := walPath(dir, 1)
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte in the first payload (after the 8-byte header).
	if _, err := f.WriteAt([]byte{0xff}, 12); err != nil {
		t.Fatal(err)
	}
	f.Close()

	if _, err := readWALPayloads(path); !errors.Is(err, ErrCorruption) {
		t.Fatalf("corrupt middle record = %v, want ErrCorruption", err)
	}
}

func TestCloseWithSnapshot(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// The snapshot may still read from its pinned memtable; the important
	// property is that Close did not deadlock and Close is idempotent.
	_, _ = snap.Get([]byte("k"))
	snap.Close()
}

func TestCanDropShadow(t *testing.T) {
	db := &DB{manifest: &manifestData{Levels: make([][]*fileMeta, 4)}}
	smallest := makeInternalKey([]byte("k"), 5, kindPut)
	largest := makeInternalKey([]byte("k"), 5, kindPut)
	db.manifest.Levels[2] = []*fileMeta{{Number: 1, Size: 10, Smallest: smallest, Largest: largest}}

	if db.canDropShadow(kindPutTTL, 9, []byte("k"), 1, 9) {
		t.Fatal("expired TTL must be kept when a lower level has the key")
	}
	if db.canDropShadow(kindDelete, 9, []byte("k"), 1, 9) {
		t.Fatal("tombstone must be kept when a lower level has the key")
	}
	if !db.canDropShadow(kindDelete, 9, []byte("other"), 1, 9) {
		t.Fatal("tombstone should be droppable when no lower level has the key")
	}
	if !db.canDropShadow(kindDelete, 9, []byte("k"), 3, 9) {
		t.Fatal("tombstone should be droppable at the last level")
	}
	if db.canDropShadow(kindPut, 9, []byte("k"), 1, 9) {
		t.Fatal("a put must never be dropped as a shadow")
	}
}

func TestStressLarge(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}
	opts := testOptions(t)
	opts.MemTableSize = 16 << 10
	opts.L0CompactionTrigger = 3
	opts.LevelBaseSize = 32 << 10
	opts.LevelMultiplier = 4
	opts.TargetFileSize = 8 << 10
	opts.BlockCacheSize = 4 << 20

	db := mustOpen(t, opts)
	defer db.Close()
	const n = 20000
	value := bytes.Repeat([]byte("v"), 100)
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("k%08d", i))
		if err := db.Put(key, value); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
		if i%5000 == 0 && i > 0 {
			if err := db.Flush(); err != nil {
				t.Fatalf("Flush %d: %v", i, err)
			}
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if stats := db.Stats(); stats.Compactions == 0 {
		t.Fatal("expected at least one compaction")
	}
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("k%08d", i))
		got, err := db.Get(key)
		if err != nil || !bytes.Equal(got, value) {
			t.Fatalf("Get %d: len=%d err=%v", i, len(got), err)
		}
	}
}

func TestOpenRemovesOrphanSST(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	orphan := sstPath(opts.Dir, 999999)
	if err := os.WriteFile(orphan, []byte("not an sstable"), 0o644); err != nil {
		t.Fatal(err)
	}
	db = mustOpen(t, opts)
	defer db.Close()
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("orphan SSTable was not removed: %v", err)
	}
	if v, err := db.Get([]byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("Get after orphan cleanup = %q, %v", v, err)
	}
}
