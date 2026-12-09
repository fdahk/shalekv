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
			// The last level has nowhere to go; compacting it would not
			// reduce its score, so skip it.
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

func (db *DB) runCompactionLocked(c *compaction) error {
	if c == nil || len(c.inputs[0]) == 0 {
		return nil
	}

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

		// Keep the newest version, all versions newer than the oldest
		// snapshot, and the first version visible to that snapshot. Older
		// versions cannot be seen by any live snapshot.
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
			// A tombstone or expired TTL entry can only be removed when no
			// lower level can contain an older value and no live snapshot
			// needs the older version. Otherwise it must stay to shadow
			// lower-level data.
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
		// Only split between user keys. Splitting a key's versions across two
		// files would make files in the same level overlap.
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
