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

// acquireState 会 pin 住一个读视图，调用方必须调用 releaseState。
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

// DB 是一个 LSM 键值存储实例。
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
	syncStats     *walSyncStats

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

	// 以下计数器全部用原子变量：Stats 可能被监控协程随时读取，
	// 而 Get/Put 是热路径，不能为了统计再加一把全局锁。
	// 计数从 Open 到 Close 累计，进程重启后归零。
	getCalls          atomic.Uint64 // 用户发起的 Get/Snapshot.Get 次数，不含 CAS/Expire/Del 的内部存在性检查
	sstProbes         atomic.Uint64 // 点查检查过的 SSTable 数，包含被 Bloom 否定的表
	sstReads          atomic.Uint64 // Bloom 判定可能存在、真正进入索引/块读取的 SSTable 数
	blockReads        atomic.Uint64 // 点查访问的 block 次数，包含 block cache 命中
	bloomChecks       atomic.Uint64 // 点查执行 Bloom 判断的次数
	bloomNegatives    atomic.Uint64 // Bloom 判定“一定不存在”的次数
	logicalWriteBytes atomic.Uint64 // 用户逻辑字节：put 计 key+value，delete 只计 key，TTL 元数据不计
	walBytes          atomic.Uint64 // WAL 物理字节：batch payload + 8B record header
	sstWriteBytes     atomic.Uint64 // flush/compaction 写出的 SST 文件逻辑字节
	flushNanos        atomic.Uint64 // flush 累计耗时
	compactionNanos   atomic.Uint64 // compaction 累计耗时
	maxPauseNanos     atomic.Uint64 // 单次 flush/compaction 的最大停顿
	stallCount        atomic.Uint64 // 写线程等待 immutable memtable flush 的次数
	stallNanos        atomic.Uint64 // 写线程等待 flush 的累计时长
}

// Open 打开（或创建）一个数据库目录。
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
		syncStats: &walSyncStats{},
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

	// 删除 manifest 未引用的 SSTable（崩溃留下的 compaction 半成品输出）。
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
	w.syncWindow = opts.GroupCommitWindow
	w.stats = db.syncStats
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

// Put 插入或覆盖一个 key。
func (db *DB) Put(key, value []byte) error {
	b := &Batch{}
	b.Put(key, value)
	return db.Write(b)
}

// PutWithTTL 插入一个 ttl 后过期的 key。
func (db *DB) PutWithTTL(key, value []byte, ttl time.Duration) error {
	b := &Batch{}
	b.PutWithTTL(key, value, ttl)
	return db.Write(b)
}

// Delete 通过写入墓碑删除 key。
func (db *DB) Delete(key []byte) error {
	b := &Batch{}
	b.Delete(key)
	return db.Write(b)
}

// DeleteIfExists 删除 key，并返回它是否存在。存在性检查与写墓碑都在写锁内
// 完成，因此并发 DEL 同一个 key 时只有一个调用会返回成功。
func (db *DB) DeleteIfExists(key []byte) (bool, error) {
	if err := db.checkClosed(); err != nil {
		return false, err
	}
	if len(key) == 0 {
		return false, fmt.Errorf("lsm: empty key")
	}
	db.writeMu.Lock()
	if err := db.checkBgErr(); err != nil {
		db.writeMu.Unlock()
		return false, err
	}
	st := db.acquireState()
	if st == nil {
		db.writeMu.Unlock()
		return false, ErrClosed
	}
	_, err := db.getRecordFromState(st, key, db.lastSeq.Load(), nil)
	db.releaseState(st)
	if err == ErrNotFound {
		db.writeMu.Unlock()
		return false, nil
	}
	if err != nil {
		db.writeMu.Unlock()
		return false, err
	}
	b := &Batch{}
	b.Delete(key)
	ticket, err := db.writeLocked(b)
	db.writeMu.Unlock()
	if err != nil {
		return false, err
	}
	// 必须在释放 writeMu 之后再等 fsync，否则其他写无法并入同一轮 group commit。
	if err := db.waitWrite(ticket); err != nil {
		return false, err
	}
	return true, nil
}

// Write 原子地应用一个 batch。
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
	ticket, err := db.writeLocked(b)
	db.writeMu.Unlock()
	if err != nil {
		return err
	}
	return db.waitWrite(ticket)
}

// writeTicket 记录一次已经追加到 WAL 的写。
//
// 为什么不等到 fsync 时再取 db.wal？因为等待期间可能发生 WAL 轮转，
// db.wal 已指向新文件；ticket 必须指向真正写入的旧 WAL。旧 WAL 的 fsync
// 由 rotateLocked 或仍在该文件上的 group leader 负责，ticket 只认偏移。
type writeTicket struct {
	w      *wal
	offset uint64
}

// waitWrite 等待 ticket 对应的 WAL 数据落盘。
//
// 前提：调用方已经释放 writeMu。如果还持有 writeMu，其他写无法追加，
// group commit 会退化回逐条 fsync，甚至与 rotateLocked 形成等待环。
func (db *DB) waitWrite(t writeTicket) error {
	if db.opts.SyncMode != SyncAlways || t.w == nil {
		return nil
	}
	if err := t.w.syncTo(t.offset); err != nil {
		// fsync 失败属于持久性错误：记录 bgErr，让后续写快速失败，
		// 避免继续往一个可能不可靠的 WAL 追加。
		db.setBgErr(err)
		return err
	}
	return nil
}

// writeLocked 在持有 writeMu 的前提下完成一次原子批写。
//
// 顺序不可交换：先追加 WAL，再写 memtable。若先写 memtable 后写 WAL，
// 崩溃恢复会丢掉已经对读可见、但从未落盘的数据。
//
// 注意：这里不再 fsync。M2 的 group commit 把“追加”和“批量 fsync”拆开：
// 本函数只负责把记录交给 WAL 并返回 ticket，调用方释放 writeMu 后再调用
// waitWrite。这样多个并发写可以共享一次 fsync。
func (db *DB) writeLocked(b *Batch) (writeTicket, error) {
	if err := db.checkBgErr(); err != nil {
		return writeTicket{}, err
	}
	for _, op := range b.ops {
		if len(op.key) == 0 {
			return writeTicket{}, fmt.Errorf("lsm: empty key")
		}
	}
	base := db.lastSeq.Load() + 1
	// 复用 WAL batch 编码缓冲。坑点：只有 append 同步写完，payload 才能
	// 放回池；如果以后 WAL 改成异步队列，必须改成拷贝或引用计数。
	bufp := batchBufferPool.Get().(*[]byte)
	payload := encodeBatchTo((*bufp)[:0], base, b.ops)
	walBytes := uint64(len(payload) + 8)
	w := db.wal
	offset, err := w.append(payload)
	// 先保存长度再回池：回池后底层数组可能被其他 goroutine 复用。
	if cap(payload) <= maxPooledBatchBuffer {
		*bufp = payload
		batchBufferPool.Put(bufp)
	}
	if err != nil {
		// WAL 可能只写了半条记录；继续追加会让后续记录接在坏记录后面，
		// 恢复时被截断。这里直接把 DB 标记为后台错误，停止后续写。
		db.setBgErr(err)
		return writeTicket{}, err
	}

	// 写放大口径：logicalWriteBytes 只算用户 key+value；delete 没有 value，
	// 只计 key；TTL 的 8B 过期时间属于元数据，不计入逻辑字节。
	// walBytes 计 WAL 真实写入量（payload + 8B record header），manifest 的
	// 写入不计入这里，否则会把空间管理开销混进写放大。
	var logical uint64
	for _, op := range b.ops {
		logical += uint64(len(op.key))
		if op.kind != kindDelete {
			logical += uint64(len(op.value))
		}
	}
	db.logicalWriteBytes.Add(logical)
	db.walBytes.Add(walBytes)

	mem := db.mem.Load()
	for i, op := range b.ops {
		ik := makeInternalKey(op.key, base+uint64(i), op.kind)
		mem.put(ik, op.rawValue())
	}
	db.lastSeq.Store(base + uint64(len(b.ops)) - 1)

	if mem.size() >= int64(db.opts.MemTableSize) {
		if err := db.rotateLocked(); err != nil {
			// 轮转失败后旧 WAL 可能已经处于不可继续写的状态；停止后续写，
			// 避免把错误掩盖成“偶发失败”。
			db.setBgErr(err)
			return writeTicket{}, err
		}
	}
	return writeTicket{w: w, offset: offset}, nil
}

// rotateLocked 把写满的 memtable 切成 immutable，并创建新 WAL。
//
// 写 stall 埋点：如果上一个 immutable 还没 flush 完，写线程会在 writeMu 内
// 等待，所有并发写一起被阻塞——这是写 P999 的主要来源之一。这里单独记录
// “等 immutable”的次数与时长，不把创建 WAL 的时间算进去。
func (db *DB) rotateLocked() error {
	var stallStart time.Time
	defer func() {
		if !stallStart.IsZero() {
			db.stallCount.Add(1)
			db.stallNanos.Add(uint64(time.Since(stallStart)))
		}
	}()
	for db.imm.Load() != nil {
		if stallStart.IsZero() {
			stallStart = time.Now()
		}
		if db.closed.Load() {
			return ErrClosed
		}
		if err := db.checkBgErr(); err != nil {
			return err
		}
		db.flushCond.Wait()
	}
	// 正常路径在这里结束等待；清零避免 defer 把后续建 WAL 的时间也算进 stall。
	if !stallStart.IsZero() {
		db.stallCount.Add(1)
		db.stallNanos.Add(uint64(time.Since(stallStart)))
		stallStart = time.Time{}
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
	newW.syncWindow = db.opts.GroupCommitWindow
	newW.stats = db.syncStats
	if err := syncDir(db.dir); err != nil {
		newW.close()
		_ = os.Remove(walPath(db.dir, walNum))
		return err
	}
	// 轮转前必须把旧 WAL 的所有 pending 记录落盘：这里复用 group commit，
	// 如果有写线程正在做 leader 就等它完成，否则自己 sync 到当前 size。
	// 只有 sync 成功后才能 close；否则 ticket 可能永远等不到自己的 offset。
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
		// Close 会同步 flush immutable memtable。
	}
	return nil
}

// Sync 强制把当前 WAL 刷到稳定存储。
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

// readStats 是一次用户点查的局部统计。
//
// 设计点：如果每探测一个 SSTable 就原子递增一次全局计数器，多核读会被同一
// 缓存行争用；所以这里先写栈上的局部结构，单次 Get 结束时统一汇总。
type readStats struct {
	sstProbes      uint64
	sstReads       uint64
	blockReads     uint64
	bloomChecks    uint64
	bloomNegatives uint64
}

// 以下方法都允许 nil receiver：CAS/Expire/DeleteIfExists 会复用点查路径，
// 但它们属于内部存在性检查，不应计入用户读放大，调用时直接传 nil。
func (rs *readStats) probeSST() {
	if rs != nil {
		rs.sstProbes++
	}
}

func (rs *readStats) readSST() {
	if rs != nil {
		rs.sstReads++
	}
}

func (rs *readStats) blockRead() {
	if rs != nil {
		rs.blockReads++
	}
}

func (rs *readStats) bloomCheck() {
	if rs != nil {
		rs.bloomChecks++
	}
}

func (rs *readStats) bloomNegative() {
	if rs != nil {
		rs.bloomNegatives++
	}
}

// recordRead 把一次用户点查的局部统计汇总到全局原子计数器。
// 注意：只在真正对外返回的 Get/Snapshot.Get 上调用；内部写路径的存在性
// 检查不计入 getCalls，否则读放大会被 CAS/EXPIRE 等操作稀释。
func (db *DB) recordRead(rs *readStats) {
	db.getCalls.Add(1)
	if rs == nil {
		return
	}
	db.sstProbes.Add(rs.sstProbes)
	db.sstReads.Add(rs.sstReads)
	db.blockReads.Add(rs.blockReads)
	db.bloomChecks.Add(rs.bloomChecks)
	db.bloomNegatives.Add(rs.bloomNegatives)
}

// recordPause 记录单次 flush/compaction 的最大停顿。
// 这里用 CAS 而不是互斥锁：维护操作本来就在后台串行执行，最大值更新冲突
// 极少，CAS 不会给读路径增加锁竞争。
func (db *DB) recordPause(d time.Duration) {
	n := uint64(d)
	for {
		old := db.maxPauseNanos.Load()
		if n <= old || db.maxPauseNanos.CompareAndSwap(old, n) {
			return
		}
	}
}

// Get 返回 key 的值；key 不存在或已过期时返回 ErrNotFound。
func (db *DB) Get(key []byte) ([]byte, error) {
	if err := db.checkClosed(); err != nil {
		return nil, err
	}
	st := db.acquireState()
	if st == nil {
		return nil, ErrClosed
	}
	defer db.releaseState(st)
	var rs readStats
	rec, err := db.getRecordFromState(st, key, db.lastSeq.Load(), &rs)
	db.recordRead(&rs)
	if err != nil {
		return nil, err
	}
	return rec.value, nil
}

// TTL 返回 key 的剩余存活时间。key 存在但没有 TTL 时 hasExpiry 为 false；
// key 不存在或已经过期时返回 ErrNotFound。
func (db *DB) TTL(key []byte) (ttl time.Duration, hasExpiry bool, err error) {
	if err := db.checkClosed(); err != nil {
		return 0, false, err
	}
	st := db.acquireState()
	if st == nil {
		return 0, false, ErrClosed
	}
	defer db.releaseState(st)
	rec, err := db.getRecordFromState(st, key, db.lastSeq.Load(), nil)
	if err != nil {
		return 0, false, err
	}
	if rec.kind != kindPutTTL {
		return 0, false, nil
	}
	remaining := time.Duration(rec.expireAt - time.Now().UnixNano())
	if remaining <= 0 {
		return 0, false, ErrNotFound
	}
	return remaining, true, nil
}

// Expire 给已存在的 key 设置 TTL；ttl <= 0 表示删除该 key，并返回它是否存在。
// 读改写过程在写锁内完成，因此不会与 Put/Delete/CAS 竞态。
func (db *DB) Expire(key []byte, ttl time.Duration) (bool, error) {
	if err := db.checkClosed(); err != nil {
		return false, err
	}
	if len(key) == 0 {
		return false, fmt.Errorf("lsm: empty key")
	}
	db.writeMu.Lock()
	if err := db.checkBgErr(); err != nil {
		db.writeMu.Unlock()
		return false, err
	}
	st := db.acquireState()
	if st == nil {
		db.writeMu.Unlock()
		return false, ErrClosed
	}
	rec, err := db.getRecordFromState(st, key, db.lastSeq.Load(), nil)
	db.releaseState(st)
	if err == ErrNotFound {
		db.writeMu.Unlock()
		return false, nil
	}
	if err != nil {
		db.writeMu.Unlock()
		return false, err
	}

	b := &Batch{}
	if ttl <= 0 {
		b.Delete(key)
	} else {
		b.PutWithTTL(key, rec.value, ttl)
	}
	ticket, err := db.writeLocked(b)
	db.writeMu.Unlock()
	if err != nil {
		return false, err
	}
	// 与 DeleteIfExists 相同：读改写必须在锁内，但 fsync 必须放到锁外，
	// 否则并发 EXPIRE/CAS 无法合并 fsync。
	if err := db.waitWrite(ticket); err != nil {
		return false, err
	}
	return true, nil
}

type record struct {
	value    []byte
	kind     byte
	expireAt int64
}

func (db *DB) getFromState(st *readState, key []byte, seq uint64) ([]byte, error) {
	rec, err := db.getRecordFromState(st, key, seq, nil)
	if err != nil {
		return nil, err
	}
	return rec.value, nil
}

// getRecordFromState 按“memtable → immutable → L0 新到旧 → L1..Ln”的顺序查找。
//
// rs 为 nil 表示调用方不关心读放大（CAS/EXPIRE/DEL 的内部检查）；用户 Get 会
// 传入局部统计，由 recordRead 汇总。这里只统计 SSTable/block，不统计 memtable
// 命中，因为 memtable 查找不产生磁盘读放大。
func (db *DB) getRecordFromState(st *readState, key []byte, seq uint64, rs *readStats) (record, error) {
	if st == nil || len(key) == 0 {
		return record{}, ErrNotFound
	}
	lookup := lookupInternalKey(key, seq)

	checkMem := func(m *memTable) (record, bool, error) {
		if m == nil {
			return record{}, false, nil
		}
		ik, raw, ok := m.get(lookup)
		if !ok || !bytes.Equal(userKey(ik), key) || seqNum(ik) > seq {
			return record{}, false, nil
		}
		rec, err := decodeRecord(ik, raw)
		return rec, true, err
	}

	if rec, found, err := checkMem(st.mem); found {
		return rec, err
	}
	if rec, found, err := checkMem(st.imm); found {
		return rec, err
	}

	// L0 文件之间 key range 可能重叠，必须从新到旧逐个探测；这里统计的是
	// “探测了几个表”，被 Bloom 否定的表也会计入 sstProbes，但不会计入 sstReads。
	if len(st.levels) > 0 {
		for _, f := range st.levels[0] {
			rs.probeSST()
			t := db.tableFor(f.Number)
			if t == nil {
				return record{}, fmt.Errorf("%w: missing table %d", ErrCorruption, f.Number)
			}
			ik, raw, found, err := t.get(lookup, seq, rs)
			if err != nil {
				return record{}, err
			}
			if found {
				return decodeRecord(ik, raw)
			}
		}
	}
	// L1+ 内文件有序不重叠，findFile 二分只选一个候选；选不中就不产生 SST 探测。
	for level := 1; level < len(st.levels); level++ {
		f := findFile(st.levels[level], key)
		if f == nil {
			continue
		}
		rs.probeSST()
		t := db.tableFor(f.Number)
		if t == nil {
			return record{}, fmt.Errorf("%w: missing table %d", ErrCorruption, f.Number)
		}
		ik, raw, found, err := t.get(lookup, seq, rs)
		if err != nil {
			return record{}, err
		}
		if found {
			return decodeRecord(ik, raw)
		}
	}
	return record{}, ErrNotFound
}

func decodeRecord(ik, raw []byte) (record, error) {
	kind := kindOf(ik)
	switch kind {
	case kindDelete:
		return record{}, ErrNotFound
	case kindPutTTL:
		if isExpired(kind, raw, time.Now().UnixNano()) {
			return record{}, ErrNotFound
		}
		v, expireAt := decodeKindValue(kind, raw)
		return record{value: cloneBytes(v), kind: kind, expireAt: expireAt}, nil
	default:
		return record{value: cloneBytes(raw), kind: kindPut}, nil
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

// NewIterator 返回 [start, end) 区间上的迭代器。迭代器会对活跃 memtable
// 持有读锁并 pin 住当前文件集合，调用方必须尽快 Close。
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

// Scan 是 NewIterator 的别名。
func (db *DB) Scan(start, end []byte) (*Iterator, error) {
	return db.NewIterator(start, end)
}

// CAS 在 key 的当前值等于 expected 时原子替换为 value；expected 为 nil
// 表示 key 必须不存在。
func (db *DB) CAS(key, expected, value []byte) (bool, error) {
	if err := db.checkClosed(); err != nil {
		return false, err
	}
	if len(key) == 0 {
		return false, fmt.Errorf("lsm: empty key")
	}
	db.writeMu.Lock()
	if err := db.checkBgErr(); err != nil {
		db.writeMu.Unlock()
		return false, err
	}

	st := db.acquireState()
	if st == nil {
		db.writeMu.Unlock()
		return false, ErrClosed
	}
	current, err := db.getFromState(st, key, db.lastSeq.Load())
	db.releaseState(st)
	if err != nil && err != ErrNotFound {
		db.writeMu.Unlock()
		return false, err
	}
	matches := (err == ErrNotFound && expected == nil) ||
		(err == nil && expected != nil && bytes.Equal(current, expected))
	if !matches {
		db.writeMu.Unlock()
		return false, nil
	}
	b := &Batch{}
	if value == nil {
		b.Delete(key)
	} else {
		b.Put(key, value)
	}
	ticket, err := db.writeLocked(b)
	db.writeMu.Unlock()
	if err != nil {
		return false, err
	}
	// CAS 的原子性由 writeMu 内的“比较 + 追加”保证；fsync 只是持久化。
	// 把 fsync 放到锁外，才能让并发 CAS 共享 group commit。
	if err := db.waitWrite(ticket); err != nil {
		return false, err
	}
	return true, nil
}

// CASBatch 在 key 的当前值等于 expected 时，原子地写入 value 并应用 extra 中的操作。
//
// 设计点：有些场景需要把“条件写一个 key”和“同步更新其他 key”作为一个原子单元。
// 普通 CAS 只能改一个 key，拆成两次写会出现中间态。这里把条件判断、key 的新值
// 以及 extra 的操作合并进同一个 Batch，最终只产生一条 WAL 记录：
//   - 崩溃恢复时整条 batch 要么重放，要么被截断；
//   - 所有 op 的序列号连续，快照读不会看到一半。
//
// 约束：
//   - expected 为 nil 表示 key 必须不存在；value 为 nil 表示删除 key；
//   - extra 不应再写 key，否则同一 batch 会出现两个版本（后者序号更大），
//     语义虽然确定但很容易误用。
//
// 与 CAS 一样，fsync 在释放 writeMu 后由 group commit 合并。
func (db *DB) CASBatch(key, expected, value []byte, extra *Batch) (bool, error) {
	if err := db.checkClosed(); err != nil {
		return false, err
	}
	if len(key) == 0 {
		return false, fmt.Errorf("lsm: empty key")
	}
	if extra != nil {
		for _, op := range extra.ops {
			if len(op.key) == 0 {
				return false, fmt.Errorf("lsm: empty key")
			}
		}
	}

	db.writeMu.Lock()
	if err := db.checkBgErr(); err != nil {
		db.writeMu.Unlock()
		return false, err
	}
	st := db.acquireState()
	if st == nil {
		db.writeMu.Unlock()
		return false, ErrClosed
	}
	current, err := db.getFromState(st, key, db.lastSeq.Load())
	db.releaseState(st)
	if err != nil && err != ErrNotFound {
		db.writeMu.Unlock()
		return false, err
	}
	matches := (err == ErrNotFound && expected == nil) ||
		(err == nil && expected != nil && bytes.Equal(current, expected))
	if !matches {
		db.writeMu.Unlock()
		return false, nil
	}

	// 把条件写和额外操作拼成同一个 Batch；writeLocked 只会生成一条 WAL 记录。
	b := &Batch{}
	if value == nil {
		b.Delete(key)
	} else {
		b.Put(key, value)
	}
	if extra != nil {
		b.ops = append(b.ops, extra.ops...)
	}
	ticket, err := db.writeLocked(b)
	db.writeMu.Unlock()
	if err != nil {
		return false, err
	}
	if err := db.waitWrite(ticket); err != nil {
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

// flushMemLocked 把 immutable memtable 写成一个 L0 SSTable。
//
// flush 停顿埋点从写 SST 开始，到 manifest 提交、readState 切换完成结束；
// 空 memtable 的快速路径不计时，否则会把无意义的切换算进 flush 延迟。
// 注意：这段代码在后台 flushLoop 或 Close 中执行，计时包含磁盘 I/O。
func (db *DB) flushMemLocked(m *memTable) (err error) {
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

	start := time.Now()
	defer func() {
		d := time.Since(start)
		db.flushNanos.Add(uint64(d))
		db.recordPause(d)
	}()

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
	// SST 写放大按文件逻辑大小统计。即使后续 manifest 提交失败、文件被删除，
	// 这些字节也已经真实写到了磁盘，因此在这里计数，而不是等提交成功后再加。
	db.sstWriteBytes.Add(uint64(meta.Size))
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

// Compact 反复执行 compaction，直到没有层超过目标大小。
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

// Flush 冻结当前 memtable，并等待它落成 L0。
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

// Close flush 未落盘数据、停止后台任务并释放文件。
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
			// 所有数据都已 flush，下次打开不需要重放 WAL。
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

// LevelStats 汇总一层的文件数与字节数。
type LevelStats struct {
	Level int
	Files int
	Size  int64
}

// Stats 是引擎某一时刻的统计快照。
//
// 读写放大字段是进程生命周期内的累计值，重启后归零；ReadAmp/WriteAmp 是
// 按累计值现算的派生指标，不是滑动窗口。做对比实验时必须在同一进程内读取，
// 或者在报告里注明重启点，否则会低估放大。
type Stats struct {
	MemTableSize  int64
	ImmutableSize int64
	Levels        []LevelStats
	Flushes       uint64
	Compactions   uint64
	CacheHits     uint64
	CacheMisses   uint64

	// 用户读路径统计。GetCalls 只统计 Get/Snapshot.Get，不含内部存在性检查。
	GetCalls       uint64
	SSTProbes      uint64
	SSTReads       uint64
	BlockReads     uint64
	BloomChecks    uint64
	BloomNegatives uint64
	// ReadAmp = (SSTProbes + BlockReads) / GetCalls，口径是“每次点查探测的
	// 表数 + 读的 block 数”。它是粗略上界：SSTProbes 包含被 Bloom 否定的表，
	// 这些表没有产生块读；精确的磁盘读放大还要结合 CacheMisses。
	ReadAmp float64

	// 用户写路径与磁盘写入统计。
	LogicalWriteBytes uint64
	WALBytes          uint64
	SSTWriteBytes     uint64
	// WriteAmp = (WALBytes + SSTWriteBytes) / LogicalWriteBytes。
	WriteAmp float64

	// 维护停顿统计。MaxPauseNanos 是单次 flush/compaction 的最大墙钟耗时，
	// 不是所有并发维护操作之和；StallCount 是写线程等待 immutable flush 的次数。
	FlushNanos      uint64
	CompactionNanos uint64
	MaxPauseNanos   uint64
	StallCount      uint64
	StallNanos      uint64

	// group commit 统计：SyncRequests 是 syncTo 调用次数（含已满足的快速返回、
	// 轮转/Close 的内部 sync）；FsyncBatches 是实际 fsync 次数。
	// AvgSyncBatch = SyncRequests / FsyncBatches，用来观察 batching 效果；
	// 快速返回的内部 sync 会让该值偏高，跨版本比较时需保持口径一致。
	SyncRequests uint64
	FsyncBatches uint64
	AvgSyncBatch float64
}

// Stats 返回当前统计快照。计数用原子变量读取，不需要持有 writeMu；
// 但 Levels/MemTableSize 依赖 readState，因此会和并发 flush/compaction
// 有一个很短的时间窗口，属于观测值而不是事务性快照。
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

	s.GetCalls = db.getCalls.Load()
	s.SSTProbes = db.sstProbes.Load()
	s.SSTReads = db.sstReads.Load()
	s.BlockReads = db.blockReads.Load()
	s.BloomChecks = db.bloomChecks.Load()
	s.BloomNegatives = db.bloomNegatives.Load()
	if s.GetCalls > 0 {
		s.ReadAmp = float64(s.SSTProbes+s.BlockReads) / float64(s.GetCalls)
	}

	s.LogicalWriteBytes = db.logicalWriteBytes.Load()
	s.WALBytes = db.walBytes.Load()
	s.SSTWriteBytes = db.sstWriteBytes.Load()
	if s.LogicalWriteBytes > 0 {
		s.WriteAmp = float64(s.WALBytes+s.SSTWriteBytes) / float64(s.LogicalWriteBytes)
	}

	s.FlushNanos = db.flushNanos.Load()
	s.CompactionNanos = db.compactionNanos.Load()
	s.MaxPauseNanos = db.maxPauseNanos.Load()
	s.StallCount = db.stallCount.Load()
	s.StallNanos = db.stallNanos.Load()

	if db.syncStats != nil {
		s.SyncRequests = db.syncStats.requests.Load()
		s.FsyncBatches = db.syncStats.batches.Load()
		if s.FsyncBatches > 0 {
			s.AvgSyncBatch = float64(s.SyncRequests) / float64(s.FsyncBatches)
		}
	}
	return s
}

// BackgroundError 返回第一个后台维护错误。
func (db *DB) BackgroundError() error {
	return db.checkBgErr()
}

// Snapshot 是一致性读视图，使用完必须 Close。
type Snapshot struct {
	db     *DB
	seq    uint64
	state  *readState
	mu     sync.Mutex
	closed bool
}

// NewSnapshot 捕获一个一致性读视图。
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

// Get 在快照的序列号上读取 key。
// Get 在快照的序列号上读取 key。快照读同样算一次用户点查，
// 因此也计入读放大；但它固定使用创建快照时的 readState，不会看到后续写入。
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	s.mu.Unlock()
	var rs readStats
	rec, err := s.db.getRecordFromState(s.state, key, s.seq, &rs)
	s.db.recordRead(&rs)
	if err != nil {
		return nil, err
	}
	return rec.value, nil
}

// NewIterator 返回快照上的迭代器；迭代器必须先于快照关闭。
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

// Close 释放快照及其 pin 住的文件。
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
