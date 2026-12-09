package lsm

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type readState struct {
	refs     int32
	mem      *memTable
	imm      *memTable
	levels   [][]*fileMeta
	obsolete []*fileMeta
}

func newReadState(mem, imm *memTable, levels [][]*fileMeta) *readState {
	return &readState{refs: 1, mem: mem, imm: imm, levels: levels}
}

// acquireState pins a read view. The caller must call releaseState.
func (db *DB) acquireState() *readState {
	for {
		st := db.state.Load()
		if st == nil {
			return nil
		}
		atomic.AddInt32(&st.refs, 1)
		if db.state.Load() == st {
			return st
		}
		db.releaseState(st)
	}
}

func (db *DB) releaseState(st *readState) {
	if st == nil {
		return
	}
	if atomic.AddInt32(&st.refs, -1) != 0 {
		return
	}
	if len(st.obsolete) == 0 {
		return
	}
	db.tableMu.Lock()
	for _, f := range st.obsolete {
		if t := db.tables[f.Number]; t != nil {
			delete(db.tables, f.Number)
			_ = t.close()
		}
	}
	db.tableMu.Unlock()
	for _, f := range st.obsolete {
		_ = os.Remove(sstPath(db.dir, f.Number))
	}
}

func (db *DB) swapState(next *readState, obsolete []*fileMeta) {
	old := db.state.Swap(next)
	if old != nil {
		old.obsolete = obsolete
	}
	db.releaseState(old)
}

func (db *DB) tableFor(num uint64) *table {
	db.tableMu.RLock()
	t := db.tables[num]
	db.tableMu.RUnlock()
	return t
}

func (db *DB) addTable(t *table) {
	db.tableMu.Lock()
	db.tables[t.fileNo] = t
	db.tableMu.Unlock()
}

// DB is an LSM key-value store.
type DB struct {
	opts Options
	dir  string

	lockFile *os.File

	writeMu   sync.Mutex
	flushCond *sync.Cond

	state atomic.Pointer[readState]
	mem   atomic.Pointer[memTable]
	imm   atomic.Pointer[memTable]

	tableMu sync.RWMutex

	lastSeq     atomic.Uint64
	nextFileNum atomic.Uint64
	walNumber   atomic.Uint64

	maintenanceMu sync.Mutex
	manifest      *manifestData
	wal           *wal

	tables map[uint64]*table
	cache  *blockCache

	flushCh   chan *memTable
	compactCh chan struct{}
	closeCh   chan struct{}
	wg        sync.WaitGroup

	bgErrMu sync.Mutex
	bgErr   error

	closed atomic.Bool

	snapshotMu sync.Mutex
	snapshots  map[uint64]int

	compactLevel int

	flushCount      atomic.Uint64
	compactionCount atomic.Uint64
}

// Open opens (or creates) a database directory.
func Open(opts Options) (*DB, error) {
	opts = opts.withDefaults()
	if opts.Dir == "" {
		return nil, fmt.Errorf("lsm: Dir is required")
	}
	if opts.MaxLevels < 2 {
		return nil, fmt.Errorf("lsm: MaxLevels must be at least 2")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(opts.Dir)
	if err != nil {
		return nil, err
	}

	db := &DB{
		opts:      opts,
		dir:       opts.Dir,
		lockFile:  lock,
		tables:    make(map[uint64]*table),
		cache:     newBlockCache(opts.BlockCacheSize),
		flushCh:   make(chan *memTable, 1),
		compactCh: make(chan struct{}, 1),
		closeCh:   make(chan struct{}),
		snapshots: make(map[uint64]int),
	}
	db.flushCond = sync.NewCond(&db.writeMu)

	cleanup := func() {
		for _, t := range db.tables {
			t.close()
		}
		if db.wal != nil {
			db.wal.close()
		}
		unlockDir(lock)
	}

	m, err := loadManifest(opts.Dir)
	if err != nil {
		cleanup()
		return nil, err
	}
	if len(m.Levels) > opts.MaxLevels {
		cleanup()
		return nil, fmt.Errorf("%w: manifest has %d levels, max is %d", ErrCorruption, len(m.Levels), opts.MaxLevels)
	}
	m.Levels = normalizeLevels(m.Levels, opts.MaxLevels)
	db.manifest = m
	db.lastSeq.Store(m.LastSequence)

	maxNum, err := maxFileNumber(opts.Dir)
	if err != nil {
		cleanup()
		return nil, err
	}
	next := m.NextFileNumber
	if maxNum+1 > next {
		next = maxNum + 1
	}
	if next == 0 {
		next = 1
	}
	db.nextFileNum.Store(next)

	// Remove SSTables that are not referenced by the manifest (partial
	// compaction outputs from a crash).
	refs := allFiles(m.Levels)
	ssts, err := listFileNumbers(opts.Dir, ".sst")
	if err != nil {
		cleanup()
		return nil, err
	}
	for _, n := range ssts {
		if _, ok := refs[n]; !ok {
			_ = os.Remove(sstPath(opts.Dir, n))
		}
	}

	for _, files := range m.Levels {
		for _, fm := range files {
			t, err := openTable(opts.Dir, fm, db.cache)
			if err != nil {
				cleanup()
				return nil, err
			}
			db.tables[fm.Number] = t
		}
	}

	if err := db.recoverWALs(); err != nil {
		cleanup()
		return nil, err
	}

	walNum := db.allocFileNum()
	w, err := createWAL(opts.Dir, walNum)
	if err != nil {
		cleanup()
		return nil, err
	}
	db.wal = w
	db.walNumber.Store(walNum)
	m.LogNumber = walNum
	m.NextFileNumber = db.nextFileNum.Load()
	m.LastSequence = db.lastSeq.Load()
	if err := saveManifest(opts.Dir, m); err != nil {
		cleanup()
		return nil, err
	}

	mem := newMemTable(walNum)
	db.mem.Store(mem)
	db.state.Store(newReadState(mem, nil, cloneLevels(m.Levels)))

	db.wg.Add(1)
	go db.flushLoop()
	db.wg.Add(1)
	go db.compactLoop()
	if opts.SyncMode == SyncInterval {
		db.wg.Add(1)
		go db.syncLoop()
	}
	db.triggerCompaction()
	return db, nil
}

func lockDir(dir string) (*os.File, error) {
	path := filepath.Join(dir, lockFilename)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, ErrLocked
	}
	return f, nil
}

func unlockDir(f *os.File) {
	if f == nil {
		return
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	_ = f.Close()
}

func (db *DB) allocFileNum() uint64 {
	return db.nextFileNum.Add(1) - 1
}

func (db *DB) checkClosed() error {
	if db.closed.Load() {
		return ErrClosed
	}
	return nil
}

func (db *DB) setBgErr(err error) {
	if err == nil {
		return
	}
	db.bgErrMu.Lock()
	if db.bgErr == nil {
		db.bgErr = err
	}
	db.bgErrMu.Unlock()
}

func (db *DB) checkBgErr() error {
	db.bgErrMu.Lock()
	defer db.bgErrMu.Unlock()
	return db.bgErr
}

func (db *DB) recoverWALs() error {
	logs, err := listFileNumbers(db.dir, ".log")
	if err != nil {
		return err
	}
	var replay []uint64
	for _, n := range logs {
		if n >= db.manifest.LogNumber {
			replay = append(replay, n)
		} else {
			_ = os.Remove(walPath(db.dir, n))
		}
	}
	if len(replay) == 0 {
		return nil
	}

	recovery := newMemTable(0)
	for _, n := range replay {
		path := walPath(db.dir, n)
		if _, err := replayWAL(path, func(payload []byte) error {
			seq, ops, err := decodeBatch(payload)
			if err != nil {
				return err
			}
			for i, op := range ops {
				s := seq + uint64(i)
				ik := makeInternalKey(op.key, s, op.kind)
				recovery.put(ik, op.rawValue())
				if s > db.lastSeq.Load() {
					db.lastSeq.Store(s)
				}
			}
			return nil
		}); err != nil {
			return wrapErr("replay "+path, err)
		}
	}

	if recovery.count() > 0 {
		num := db.allocFileNum()
		w, err := newTableWriter(db.dir, num, db.opts)
		if err != nil {
			return err
		}
		iter := recovery.newIterator()
		for ; iter.Valid(); iter.Next() {
			if err := w.add(iter.Key(), iter.Value()); err != nil {
				iter.Close()
				w.abort()
				return err
			}
		}
		iter.Close()
		meta, err := w.finish()
		if err != nil {
			return err
		}
		db.manifest.Levels[0] = append([]*fileMeta{meta}, db.manifest.Levels[0]...)
		t, err := openTable(db.dir, meta, db.cache)
		if err != nil {
			return err
		}
		db.tables[meta.Number] = t
	}

	db.manifest.NextFileNumber = db.nextFileNum.Load()
	db.manifest.LastSequence = db.lastSeq.Load()
	db.manifest.LogNumber = db.nextFileNum.Load()
	if err := saveManifest(db.dir, db.manifest); err != nil {
		return err
	}
	for _, n := range replay {
		_ = os.Remove(walPath(db.dir, n))
	}
	return nil
}

// Put inserts or overwrites a key.
func (db *DB) Put(key, value []byte) error {
	b := &Batch{}
	b.Put(key, value)
	return db.Write(b)
}

// PutWithTTL inserts a key that expires after ttl.
func (db *DB) PutWithTTL(key, value []byte, ttl time.Duration) error {
	b := &Batch{}
	b.PutWithTTL(key, value, ttl)
	return db.Write(b)
}

// Delete removes a key by writing a tombstone.
func (db *DB) Delete(key []byte) error {
	b := &Batch{}
	b.Delete(key)
	return db.Write(b)
}

// Write atomically applies a batch.
func (db *DB) Write(b *Batch) error {
	if b == nil || len(b.ops) == 0 {
		return nil
	}
	if err := db.checkClosed(); err != nil {
		return err
	}
	if err := db.checkBgErr(); err != nil {
		return err
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	return db.writeLocked(b)
}

func (db *DB) writeLocked(b *Batch) error {
	if err := db.checkBgErr(); err != nil {
		return err
	}
	for _, op := range b.ops {
		if len(op.key) == 0 {
			return fmt.Errorf("lsm: empty key")
		}
	}
	base := db.lastSeq.Load() + 1
	payload := encodeBatch(base, b.ops)
	if err := db.wal.append(payload); err != nil {
		return err
	}
	mem := db.mem.Load()
	for i, op := range b.ops {
		ik := makeInternalKey(op.key, base+uint64(i), op.kind)
		mem.put(ik, op.rawValue())
	}
	db.lastSeq.Store(base + uint64(len(b.ops)) - 1)

	if db.opts.SyncMode == SyncAlways {
		if err := db.wal.sync(); err != nil {
			return err
		}
	}
	if mem.size() >= int64(db.opts.MemTableSize) {
		if err := db.rotateLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) rotateLocked() error {
	for db.imm.Load() != nil {
		if db.closed.Load() {
			return ErrClosed
		}
		if err := db.checkBgErr(); err != nil {
			return err
		}
		db.flushCond.Wait()
	}
	if db.closed.Load() {
		return ErrClosed
	}
	if err := db.checkBgErr(); err != nil {
		return err
	}

	oldMem := db.mem.Load()
	oldWAL := db.wal
	walNum := db.allocFileNum()
	newW, err := createWAL(db.dir, walNum)
	if err != nil {
		return err
	}
	if err := syncDir(db.dir); err != nil {
		newW.close()
		_ = os.Remove(walPath(db.dir, walNum))
		return err
	}
	if err := oldWAL.sync(); err != nil {
		newW.close()
		_ = os.Remove(walPath(db.dir, walNum))
		return err
	}
	if err := oldWAL.close(); err != nil {
		newW.close()
		_ = os.Remove(walPath(db.dir, walNum))
		return err
	}

	db.wal = newW
	db.walNumber.Store(walNum)
	newMem := newMemTable(walNum)
	db.imm.Store(oldMem)
	db.mem.Store(newMem)

	st := db.state.Load()
	if st == nil {
		return ErrClosed
	}
	db.swapState(newReadState(newMem, oldMem, st.levels), nil)

	select {
	case db.flushCh <- oldMem:
	case <-db.closeCh:
		// Close will flush the immutable memtable synchronously.
	}
	return nil
}

// Sync forces the current WAL to stable storage.
func (db *DB) Sync() error {
	if err := db.checkClosed(); err != nil {
		return err
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.wal == nil {
		return nil
	}
	return db.wal.sync()
}

// Get returns the value for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	if err := db.checkClosed(); err != nil {
		return nil, err
	}
	st := db.acquireState()
	if st == nil {
		return nil, ErrClosed
	}
	defer db.releaseState(st)
	return db.getFromState(st, key, db.lastSeq.Load())
}

func (db *DB) getFromState(st *readState, key []byte, seq uint64) ([]byte, error) {
	if st == nil || len(key) == 0 {
		return nil, ErrNotFound
	}
	lookup := lookupInternalKey(key, seq)

	checkMem := func(m *memTable) ([]byte, bool, error) {
		if m == nil {
			return nil, false, nil
		}
		ik, raw, ok := m.get(lookup)
		if !ok || !bytes.Equal(userKey(ik), key) || seqNum(ik) > seq {
			return nil, false, nil
		}
		v, err := decodeResult(ik, raw)
		return v, true, err
	}

	if v, found, err := checkMem(st.mem); found {
		return v, err
	}
	if v, found, err := checkMem(st.imm); found {
		return v, err
	}

	if len(st.levels) > 0 {
		for _, f := range st.levels[0] {
			t := db.tableFor(f.Number)
			if t == nil {
				return nil, fmt.Errorf("%w: missing table %d", ErrCorruption, f.Number)
			}
			ik, raw, found, err := t.get(lookup, seq)
			if err != nil {
				return nil, err
			}
			if found {
				return decodeResult(ik, raw)
			}
		}
	}
	for level := 1; level < len(st.levels); level++ {
		f := findFile(st.levels[level], key)
		if f == nil {
			continue
		}
		t := db.tableFor(f.Number)
		if t == nil {
			return nil, fmt.Errorf("%w: missing table %d", ErrCorruption, f.Number)
		}
		ik, raw, found, err := t.get(lookup, seq)
		if err != nil {
			return nil, err
		}
		if found {
			return decodeResult(ik, raw)
		}
	}
	return nil, ErrNotFound
}

func decodeResult(ik, raw []byte) ([]byte, error) {
	switch kindOf(ik) {
	case kindDelete:
		return nil, ErrNotFound
	case kindPutTTL:
		if isExpired(kindOf(ik), raw, time.Now().UnixNano()) {
			return nil, ErrNotFound
		}
		v, _ := decodeKindValue(kindOf(ik), raw)
		return cloneBytes(v), nil
	default:
		return cloneBytes(raw), nil
	}
}

func findFile(files []*fileMeta, key []byte) *fileMeta {
	idx := sort.Search(len(files), func(i int) bool {
		return bytes.Compare(userKey(files[i].Largest), key) >= 0
	})
	if idx < len(files) && bytes.Compare(userKey(files[idx].Smallest), key) <= 0 {
		return files[idx]
	}
	return nil
}

func (db *DB) buildIters(st *readState) ([]InternalIterator, error) {
	iters := make([]InternalIterator, 0, 2)
	if st.mem != nil {
		iters = append(iters, st.mem.newIterator())
	}
	if st.imm != nil {
		iters = append(iters, st.imm.newIterator())
	}
	for _, files := range st.levels {
		for _, f := range files {
			t := db.tableFor(f.Number)
			if t == nil {
				for _, it := range iters {
					it.Close()
				}
				return nil, fmt.Errorf("%w: missing table %d", ErrCorruption, f.Number)
			}
			iters = append(iters, t.newIterator())
		}
	}
	return iters, nil
}

// NewIterator returns an iterator over [start, end). The iterator holds a read
// lock on the active memtable and pins the current file set, so callers must
// Close it promptly.
func (db *DB) NewIterator(start, end []byte) (*Iterator, error) {
	if err := db.checkClosed(); err != nil {
		return nil, err
	}
	st := db.acquireState()
	if st == nil {
		return nil, ErrClosed
	}
	seq := db.lastSeq.Load()
	iters, err := db.buildIters(st)
	if err != nil {
		db.releaseState(st)
		return nil, err
	}
	db.registerSeq(seq)
	return newUserIterator(newMergeIter(iters), seq, start, end, func() {
		db.unregisterSeq(seq)
		db.releaseState(st)
	}), nil
}

// Scan is an alias for NewIterator.
func (db *DB) Scan(start, end []byte) (*Iterator, error) {
	return db.NewIterator(start, end)
}

// CAS atomically replaces the value of key if it equals expected. A nil
// expected means the key must be absent.
func (db *DB) CAS(key, expected, value []byte) (bool, error) {
	if err := db.checkClosed(); err != nil {
		return false, err
	}
	if len(key) == 0 {
		return false, fmt.Errorf("lsm: empty key")
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if err := db.checkBgErr(); err != nil {
		return false, err
	}

	st := db.acquireState()
	if st == nil {
		return false, ErrClosed
	}
	current, err := db.getFromState(st, key, db.lastSeq.Load())
	db.releaseState(st)
	if err != nil && err != ErrNotFound {
		return false, err
	}
	matches := (err == ErrNotFound && expected == nil) ||
		(err == nil && expected != nil && bytes.Equal(current, expected))
	if !matches {
		return false, nil
	}
	b := &Batch{}
	if value == nil {
		b.Delete(key)
	} else {
		b.Put(key, value)
	}
	if err := db.writeLocked(b); err != nil {
		return false, err
	}
	return true, nil
}

func (db *DB) flushLoop() {
	defer db.wg.Done()
	for {
		select {
		case m := <-db.flushCh:
			db.maintenanceMu.Lock()
			err := db.flushMemLocked(m)
			db.maintenanceMu.Unlock()
			if err != nil {
				db.setBgErr(err)
				db.flushCond.Broadcast()
				return
			}
			db.triggerCompaction()
		case <-db.closeCh:
			return
		}
	}
}

func (db *DB) compactLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.compactCh:
			for {
				db.maintenanceMu.Lock()
				c := db.pickCompaction()
				if c == nil {
					db.maintenanceMu.Unlock()
					break
				}
				err := db.runCompactionLocked(c)
				db.maintenanceMu.Unlock()
				if err != nil {
					db.setBgErr(err)
					return
				}
			}
		case <-db.closeCh:
			return
		}
	}
}

func (db *DB) syncLoop() {
	defer db.wg.Done()
	ticker := time.NewTicker(db.opts.SyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			db.writeMu.Lock()
			if db.wal != nil {
				if err := db.wal.sync(); err != nil {
					db.setBgErr(err)
				}
			}
			db.writeMu.Unlock()
		case <-db.closeCh:
			return
		}
	}
}

func (db *DB) triggerCompaction() {
	select {
	case db.compactCh <- struct{}{}:
	default:
	}
}

func (db *DB) flushMemLocked(m *memTable) error {
	if m == nil {
		return nil
	}
	if m.count() == 0 {
		st := db.state.Load()
		if st == nil {
			return ErrClosed
		}
		next := newReadState(st.mem, st.imm, cloneLevels(db.manifest.Levels))
		clearedImm := st.imm == m
		if clearedImm {
			next.imm = nil
		}
		db.swapState(next, nil)
		if clearedImm {
			db.imm.Store(nil)
		}
		db.flushCond.Broadcast()
		return nil
	}

	num := db.allocFileNum()
	w, err := newTableWriter(db.dir, num, db.opts)
	if err != nil {
		return err
	}
	iter := m.newIterator()
	for ; iter.Valid(); iter.Next() {
		if err := w.add(iter.Key(), iter.Value()); err != nil {
			iter.Close()
			w.abort()
			return err
		}
	}
	iter.Close()
	meta, err := w.finish()
	if err != nil {
		return err
	}
	t, err := openTable(db.dir, meta, db.cache)
	if err != nil {
		_ = os.Remove(sstPath(db.dir, meta.Number))
		return err
	}

	nextMeta := cloneManifest(db.manifest)
	nextMeta.Levels[0] = append([]*fileMeta{meta}, nextMeta.Levels[0]...)
	nextMeta.LogNumber = db.walNumber.Load()
	nextMeta.NextFileNumber = db.nextFileNum.Load()
	nextMeta.LastSequence = db.lastSeq.Load()
	if err := saveManifest(db.dir, nextMeta); err != nil {
		t.close()
		_ = os.Remove(sstPath(db.dir, meta.Number))
		return err
	}
	db.manifest = nextMeta

	db.addTable(t)
	st := db.state.Load()
	if st == nil {
		return ErrClosed
	}
	next := newReadState(st.mem, st.imm, cloneLevels(db.manifest.Levels))
	clearedImm := st.imm == m
	if clearedImm {
		next.imm = nil
	}
	db.swapState(next, nil)
	if clearedImm {
		db.imm.Store(nil)
	}

	if m.walNumber != 0 && m.walNumber != db.walNumber.Load() {
		_ = os.Remove(walPath(db.dir, m.walNumber))
	}
	db.flushCount.Add(1)
	db.flushCond.Broadcast()
	return nil
}

// Compact runs compactions until no level exceeds its target.
func (db *DB) Compact() error {
	if err := db.checkClosed(); err != nil {
		return err
	}
	for {
		db.maintenanceMu.Lock()
		c := db.pickCompaction()
		if c == nil {
			db.maintenanceMu.Unlock()
			return nil
		}
		err := db.runCompactionLocked(c)
		db.maintenanceMu.Unlock()
		if err != nil {
			return err
		}
	}
}

// Flush freezes the current memtable and waits until it reaches L0.
func (db *DB) Flush() error {
	if err := db.checkClosed(); err != nil {
		return err
	}
	db.writeMu.Lock()
	if db.mem.Load().count() == 0 {
		if db.imm.Load() == nil {
			db.writeMu.Unlock()
			return nil
		}
	} else if err := db.rotateLocked(); err != nil {
		db.writeMu.Unlock()
		return err
	}
	for db.imm.Load() != nil {
		if db.closed.Load() {
			db.writeMu.Unlock()
			return ErrClosed
		}
		if err := db.checkBgErr(); err != nil {
			db.writeMu.Unlock()
			return err
		}
		db.flushCond.Wait()
	}
	db.writeMu.Unlock()
	return nil
}

// Close flushes outstanding data, stops background work and releases files.
func (db *DB) Close() error {
	if db.closed.Swap(true) {
		return nil
	}
	close(db.closeCh)
	db.flushCond.Broadcast()
	db.wg.Wait()

	var firstErr error
	db.writeMu.Lock()
	db.maintenanceMu.Lock()

	if imm := db.imm.Load(); imm != nil {
		if err := db.flushMemLocked(imm); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if mem := db.mem.Load(); mem != nil && mem.count() > 0 {
		if err := db.flushMemLocked(mem); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if db.wal != nil {
		if err := db.wal.sync(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := db.wal.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if db.manifest != nil {
		db.manifest.NextFileNumber = db.nextFileNum.Load()
		db.manifest.LastSequence = db.lastSeq.Load()
		if firstErr == nil {
			// Everything was flushed; no WAL replay is needed on next open.
			db.manifest.LogNumber = db.nextFileNum.Load()
		}
		if err := saveManifest(db.dir, db.manifest); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	db.maintenanceMu.Unlock()
	db.writeMu.Unlock()

	if firstErr == nil {
		logs, _ := listFileNumbers(db.dir, ".log")
		for _, n := range logs {
			_ = os.Remove(walPath(db.dir, n))
		}
	}

	old := db.state.Swap(nil)
	db.releaseState(old)
	db.tableMu.Lock()
	for _, t := range db.tables {
		_ = t.close()
	}
	db.tables = nil
	db.tableMu.Unlock()

	unlockDir(db.lockFile)
	db.lockFile = nil
	return firstErr
}

// LevelStats summarizes one level.
type LevelStats struct {
	Level int
	Files int
	Size  int64
}

// Stats is a point-in-time summary of the engine.
type Stats struct {
	MemTableSize  int64
	ImmutableSize int64
	Levels        []LevelStats
	Flushes       uint64
	Compactions   uint64
	CacheHits     uint64
	CacheMisses   uint64
}

func (db *DB) Stats() Stats {
	st := db.acquireState()
	if st == nil {
		return Stats{}
	}
	defer db.releaseState(st)
	var s Stats
	if st.mem != nil {
		s.MemTableSize = st.mem.size()
	}
	if st.imm != nil {
		s.ImmutableSize = st.imm.size()
	}
	for level, files := range st.levels {
		ls := LevelStats{Level: level, Files: len(files)}
		for _, f := range files {
			ls.Size += f.Size
		}
		s.Levels = append(s.Levels, ls)
	}
	s.Flushes = db.flushCount.Load()
	s.Compactions = db.compactionCount.Load()
	s.CacheHits, s.CacheMisses = db.cache.stats()
	return s
}

// BackgroundError returns the first background maintenance error.
func (db *DB) BackgroundError() error {
	return db.checkBgErr()
}

// Snapshot is a consistent read view. It must be closed.
type Snapshot struct {
	db     *DB
	seq    uint64
	state  *readState
	mu     sync.Mutex
	closed bool
}

// NewSnapshot captures a consistent read view.
func (db *DB) NewSnapshot() (*Snapshot, error) {
	if err := db.checkClosed(); err != nil {
		return nil, err
	}
	st := db.acquireState()
	if st == nil {
		return nil, ErrClosed
	}
	seq := db.lastSeq.Load()
	db.registerSeq(seq)
	s := &Snapshot{db: db, seq: seq, state: st}
	return s, nil
}

// Get reads a key at the snapshot's sequence.
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	s.mu.Unlock()
	return s.db.getFromState(s.state, key, s.seq)
}

// NewIterator returns an iterator at the snapshot. The iterator must be closed
// before the snapshot.
func (s *Snapshot) NewIterator(start, end []byte) (*Iterator, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	s.mu.Unlock()
	iters, err := s.db.buildIters(s.state)
	if err != nil {
		return nil, err
	}
	return newUserIterator(newMergeIter(iters), s.seq, start, end, nil), nil
}

// Close releases the snapshot and its pinned files.
func (s *Snapshot) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	s.db.unregisterSeq(s.seq)
	s.db.releaseState(s.state)
	return nil
}

func (db *DB) registerSeq(seq uint64) {
	db.snapshotMu.Lock()
	db.snapshots[seq]++
	db.snapshotMu.Unlock()
}

func (db *DB) unregisterSeq(seq uint64) {
	db.snapshotMu.Lock()
	if n := db.snapshots[seq]; n <= 1 {
		delete(db.snapshots, seq)
	} else {
		db.snapshots[seq] = n - 1
	}
	db.snapshotMu.Unlock()
}

func (db *DB) oldestSnapshot() uint64 {
	db.snapshotMu.Lock()
	defer db.snapshotMu.Unlock()
	if len(db.snapshots) == 0 {
		return db.lastSeq.Load()
	}
	min := ^uint64(0)
	for seq := range db.snapshots {
		if seq < min {
			min = seq
		}
	}
	return min
}
