package lsm

import (
	"bytes"
	"fmt"
	"os"
	"sort"
	"time"
)

type compaction struct {
	level       int
	outputLevel int
	inputs      [2][]*fileMeta
}

func (db *DB) pickCompaction() *compaction {
	levels := db.manifest.Levels
	bestLevel := -1
	bestScore := 0.0
	for level := 0; level < len(levels); level++ {
		if level == len(levels)-1 {
			// 最后一层没有更低层可去，合并它不会降低分数，直接跳过。
			continue
		}
		var score float64
		if level == 0 {
			score = float64(len(levels[0])) / float64(db.opts.L0CompactionTrigger)
		} else {
			var size int64
			for _, f := range levels[level] {
				size += f.Size
			}
			max := db.opts.maxBytesForLevel(level)
			if max <= 0 {
				continue
			}
			score = float64(size) / float64(max)
		}
		if score > bestScore {
			bestScore = score
			bestLevel = level
		}
	}
	if bestLevel < 0 || bestScore < 1.0 {
		return nil
	}

	c := &compaction{level: bestLevel, outputLevel: bestLevel + 1}
	if bestLevel == 0 {
		c.inputs[0] = append([]*fileMeta(nil), levels[0]...)
	} else {
		files := levels[bestLevel]
		if len(files) == 0 {
			return nil
		}
		idx := db.compactLevel % len(files)
		db.compactLevel++
		c.inputs[0] = []*fileMeta{files[idx]}
	}
	if c.outputLevel >= len(levels) {
		c.outputLevel = bestLevel
	}
	if bestLevel == 0 && c.outputLevel != 0 {
		smallest, largest := userRange(c.inputs[0])
		c.inputs[1] = overlappingFiles(levels[1], smallest, largest)
	} else if bestLevel > 0 && c.outputLevel != bestLevel {
		smallest, largest := userRange(c.inputs[0])
		c.inputs[1] = overlappingFiles(levels[bestLevel+1], smallest, largest)
	}
	return c
}

func (db *DB) canDropShadow(kind byte, seq uint64, userKey []byte, outputLevel int, oldest uint64) bool {
	if kind != kindDelete && kind != kindPutTTL {
		return false
	}
	base := outputLevel >= len(db.manifest.Levels)-1 || !db.hasKeyBelow(userKey, outputLevel)
	return base && seq <= oldest
}

func (db *DB) hasKeyBelow(key []byte, outputLevel int) bool {
	for level := outputLevel + 1; level < len(db.manifest.Levels); level++ {
		for _, f := range db.manifest.Levels[level] {
			if bytes.Compare(userKey(f.Smallest), key) <= 0 && bytes.Compare(userKey(f.Largest), key) >= 0 {
				return true
			}
		}
	}
	return false
}

// runCompactionLocked 执行一次 leveled compaction。
//
// compaction 停顿埋点覆盖整个函数（读输入 SST、merge、写输出 SST、提交
// manifest）。它运行在后台 compactLoop 中，与写路径争抢磁盘和 CPU，是写
// P999 抖动的重要来源；另外 sstWriteBytes 会累计所有输出文件，包括后续因
// manifest 失败而删除的文件——物理写入已经发生。
func (db *DB) runCompactionLocked(c *compaction) (err error) {
	if c == nil || len(c.inputs[0]) == 0 {
		return nil
	}
	start := time.Now()
	defer func() {
		d := time.Since(start)
		db.compactionNanos.Add(uint64(d))
		db.recordPause(d)
	}()

	var iters []InternalIterator
	for _, files := range c.inputs {
		for _, f := range files {
			t := db.tableFor(f.Number)
			if t == nil {
				return fmt.Errorf("%w: missing table %d", ErrCorruption, f.Number)
			}
			iters = append(iters, t.newIterator())
		}
	}
	if len(iters) == 0 {
		return nil
	}
	merge := newMergeIter(iters)
	defer merge.Close()
	merge.Seek(makeInternalKey(nil, 0, kindDelete))

	var writer *tableWriter
	var outputs []*fileMeta
	var currentSize int64

	finishWriter := func() error {
		if writer == nil {
			return nil
		}
		meta, err := writer.finish()
		writer = nil
		if err != nil {
			return err
		}
		// 输出文件一定已经落盘（finish 内部会 Sync），无论后续 manifest 是否
		// 提交成功，写放大都应该计入这些字节。
		db.sstWriteBytes.Add(uint64(meta.Size))
		outputs = append(outputs, meta)
		currentSize = 0
		return nil
	}
	cleanup := func() {
		if writer != nil {
			writer.abort()
			writer = nil
		}
		for _, m := range outputs {
			_ = os.Remove(sstPath(db.dir, m.Number))
		}
	}

	oldest := db.oldestSnapshot()
	now := time.Now().UnixNano()

	for merge.Valid() {
		uk := cloneBytes(userKey(merge.Key()))
		var group []kvEntry
		for merge.Valid() && bytes.Equal(userKey(merge.Key()), uk) {
			ik := cloneBytes(merge.Key())
			if len(group) == 0 || !bytes.Equal(group[len(group)-1].key, ik) {
				group = append(group, kvEntry{key: ik, value: cloneBytes(merge.Value())})
			}
			merge.Next()
		}
		if len(group) == 0 {
			continue
		}

		// 保留最新版本、所有比最老快照更新的版本，以及最老快照可见的第一个
		// 版本；再老的版本不会被任何存活快照看到，可以安全丢弃。
		kept := make([]kvEntry, 0, len(group))
		for _, e := range group {
			kept = append(kept, e)
			if seqNum(e.key) <= oldest {
				break
			}
		}
		newest := kept[0]
		newestKind := kindOf(newest.key)
		expiredTTL := newestKind == kindPutTTL && isExpired(newestKind, newest.value, now)
		if (newestKind == kindDelete || expiredTTL) &&
			db.canDropShadow(newestKind, seqNum(newest.key), uk, c.outputLevel, oldest) {
			// 墓碑或过期 TTL 只有在“下层不可能有更老的值，且没有快照需要
			// 旧版本”时才能删除；否则必须保留，用来遮挡下层数据，防止
			// 已删除的 key 复活。
			continue
		}

		for _, e := range kept {
			if writer == nil {
				num := db.allocFileNum()
				w, err := newTableWriter(db.dir, num, db.opts)
				if err != nil {
					cleanup()
					return err
				}
				writer = w
				currentSize = 0
			}
			if err := writer.add(e.key, e.value); err != nil {
				cleanup()
				return err
			}
			currentSize += int64(len(e.key) + len(e.value) + 10)
		}
		// 只能在 user key 边界切文件：如果把同一个 key 的多个版本拆到两个
		// 文件，同层文件就会出现 key range 重叠，破坏 L1+ 的二分查找前提。
		if currentSize >= db.opts.TargetFileSize {
			if err := finishWriter(); err != nil {
				cleanup()
				return err
			}
		}
	}
	if err := merge.Err(); err != nil {
		cleanup()
		return err
	}
	if err := finishWriter(); err != nil {
		cleanup()
		return err
	}

	newTables := make(map[uint64]*table, len(outputs))
	for _, m := range outputs {
		t, err := openTable(db.dir, m, db.cache)
		if err != nil {
			for _, nt := range newTables {
				nt.close()
			}
			cleanup()
			return err
		}
		newTables[m.Number] = t
	}

	inputSet := make(map[uint64]struct{})
	for _, files := range c.inputs {
		for _, f := range files {
			inputSet[f.Number] = struct{}{}
		}
	}
	nextMeta := cloneManifest(db.manifest)
	for level := range nextMeta.Levels {
		filtered := nextMeta.Levels[level][:0]
		for _, f := range nextMeta.Levels[level] {
			if _, ok := inputSet[f.Number]; !ok {
				filtered = append(filtered, f)
			}
		}
		nextMeta.Levels[level] = filtered
	}
	nextMeta.Levels[c.outputLevel] = append(nextMeta.Levels[c.outputLevel], outputs...)
	if c.outputLevel > 0 {
		sort.Slice(nextMeta.Levels[c.outputLevel], func(i, j int) bool {
			return compareInternal(nextMeta.Levels[c.outputLevel][i].Smallest, nextMeta.Levels[c.outputLevel][j].Smallest) < 0
		})
	}
	nextMeta.NextFileNumber = db.nextFileNum.Load()
	nextMeta.LastSequence = db.lastSeq.Load()
	if err := saveManifest(db.dir, nextMeta); err != nil {
		for _, nt := range newTables {
			nt.close()
		}
		cleanup()
		return err
	}
	db.manifest = nextMeta

	db.tableMu.Lock()
	for num, t := range newTables {
		db.tables[num] = t
	}
	db.tableMu.Unlock()

	st := db.state.Load()
	if st == nil {
		return ErrClosed
	}
	next := newReadState(st.mem, st.imm, cloneLevels(db.manifest.Levels))
	var obsolete []*fileMeta
	obsolete = append(obsolete, c.inputs[0]...)
	obsolete = append(obsolete, c.inputs[1]...)
	db.swapState(next, obsolete)
	db.compactionCount.Add(1)
	return nil
}
