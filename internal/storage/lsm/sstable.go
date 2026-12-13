package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
)

const (
	sstMagic      = "SHALEKV1"
	sstVersion    = uint32(1)
	sstFooterSize = 48
)

type indexEntry struct {
	lastKey []byte
	offset  int64
	size    int64
}

type tableWriter struct {
	path     string
	fileNum  uint64
	opts     Options
	f        *os.File
	bw       *bufio.Writer
	offset   int64
	cur      []kvEntry
	curSize  int
	index    []indexEntry
	hashes   []uint64
	smallest []byte
	largest  []byte
	finished bool

	// blockBuf 复用于同一个 writer 的每个输出 block，减少 flush/compaction
	// 期间的 block 编码分配。writeBlock 同步写完，返回后可安全覆盖。
	blockBuf []byte
}

func newTableWriter(dir string, fileNum uint64, opts Options) (*tableWriter, error) {
	path := sstPath(dir, fileNum)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &tableWriter{
		path:     path,
		fileNum:  fileNum,
		opts:     opts,
		f:        f,
		bw:       bufio.NewWriterSize(f, 64<<10),
		blockBuf: make([]byte, 0, opts.BlockSize),
	}, nil
}

func (w *tableWriter) add(ik, value []byte) error {
	if w.finished {
		return fmt.Errorf("lsm: table writer already finished")
	}
	key := cloneBytes(ik)
	val := cloneBytes(value)
	if w.smallest == nil {
		w.smallest = cloneBytes(key)
	}
	w.largest = cloneBytes(key)
	w.hashes = append(w.hashes, bloomHash(userKey(key)))
	w.cur = append(w.cur, kvEntry{key: key, value: val})
	w.curSize += len(key) + len(val) + 10
	if w.curSize >= w.opts.BlockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *tableWriter) flushBlock() error {
	if len(w.cur) == 0 {
		return nil
	}
	data := encodeBlockTo(w.blockBuf[:0], w.cur)
	w.blockBuf = data
	offset := w.offset
	n, err := writeBlock(w.bw, data)
	if err != nil {
		return err
	}
	w.offset += n
	w.index = append(w.index, indexEntry{
		lastKey: cloneBytes(w.cur[len(w.cur)-1].key),
		offset:  offset,
		size:    n,
	})
	w.cur = nil
	w.curSize = 0
	return nil
}

func encodeFooter(indexOffset, indexSize, bloomOffset, bloomSize int64) []byte {
	b := make([]byte, sstFooterSize)
	copy(b[:8], sstMagic)
	binary.BigEndian.PutUint32(b[8:12], sstVersion)
	binary.BigEndian.PutUint64(b[12:20], uint64(indexOffset))
	binary.BigEndian.PutUint64(b[20:28], uint64(indexSize))
	binary.BigEndian.PutUint64(b[28:36], uint64(bloomOffset))
	binary.BigEndian.PutUint64(b[36:44], uint64(bloomSize))
	binary.BigEndian.PutUint32(b[44:48], crc32.Checksum(b[:44], castagnoli))
	return b
}

func (w *tableWriter) finish() (*fileMeta, error) {
	if w.finished {
		return nil, fmt.Errorf("lsm: table writer already finished")
	}
	if err := w.flushBlock(); err != nil {
		w.abort()
		return nil, err
	}
	if w.smallest == nil {
		w.abort()
		return nil, fmt.Errorf("lsm: refusing to write an empty SSTable")
	}

	var indexBuf []byte
	for _, e := range w.index {
		indexBuf = binary.AppendUvarint(indexBuf, uint64(len(e.lastKey)))
		indexBuf = append(indexBuf, e.lastKey...)
		indexBuf = binary.BigEndian.AppendUint64(indexBuf, uint64(e.offset))
		indexBuf = binary.BigEndian.AppendUint64(indexBuf, uint64(e.size))
	}
	indexOffset := w.offset
	n, err := writeBlock(w.bw, indexBuf)
	if err != nil {
		w.abort()
		return nil, err
	}
	w.offset += n
	indexSize := n

	bloom := newBloomFilter(w.hashes, w.opts.BloomBitsPerKey)
	bloomOffset := w.offset
	n, err = writeBlock(w.bw, bloom.encode())
	if err != nil {
		w.abort()
		return nil, err
	}
	w.offset += n
	bloomSize := n

	footer := encodeFooter(indexOffset, indexSize, bloomOffset, bloomSize)
	if err := writeFull(w.bw, footer); err != nil {
		w.abort()
		return nil, err
	}
	w.offset += int64(len(footer))

	if err := w.bw.Flush(); err != nil {
		w.abort()
		return nil, err
	}
	if err := w.f.Sync(); err != nil {
		w.abort()
		return nil, err
	}
	if err := w.f.Close(); err != nil {
		w.abort()
		return nil, err
	}
	stat, err := os.Stat(w.path)
	if err != nil {
		return nil, err
	}
	w.finished = true
	return &fileMeta{
		Number:   w.fileNum,
		Size:     stat.Size(),
		Smallest: cloneBytes(w.smallest),
		Largest:  cloneBytes(w.largest),
	}, nil
}

func (w *tableWriter) abort() {
	if w.finished {
		return
	}
	w.finished = true
	if w.f != nil {
		w.f.Close()
	}
	os.Remove(w.path)
}

type table struct {
	f      *os.File
	meta   *fileMeta
	index  []indexEntry
	bloom  *bloomFilter
	cache  *blockCache
	fileNo uint64
}

func openTable(dir string, meta *fileMeta, cache *blockCache) (*table, error) {
	path := sstPath(dir, meta.Number)
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	stat, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if stat.Size() != meta.Size {
		f.Close()
		return nil, fmt.Errorf("%w: SSTable %d size mismatch", ErrCorruption, meta.Number)
	}
	if stat.Size() < sstFooterSize {
		f.Close()
		return nil, fmt.Errorf("%w: short SSTable %d", ErrCorruption, meta.Number)
	}
	footer := make([]byte, sstFooterSize)
	if _, err := f.ReadAt(footer, stat.Size()-sstFooterSize); err != nil {
		f.Close()
		return nil, err
	}
	if string(footer[:8]) != sstMagic {
		f.Close()
		return nil, fmt.Errorf("%w: bad SSTable magic", ErrCorruption)
	}
	if binary.BigEndian.Uint32(footer[8:12]) != sstVersion {
		f.Close()
		return nil, fmt.Errorf("%w: bad SSTable version", ErrCorruption)
	}
	if crc32.Checksum(footer[:44], castagnoli) != binary.BigEndian.Uint32(footer[44:48]) {
		f.Close()
		return nil, fmt.Errorf("%w: bad SSTable footer checksum", ErrCorruption)
	}
	indexOffset := int64(binary.BigEndian.Uint64(footer[12:20]))
	indexSize := int64(binary.BigEndian.Uint64(footer[20:28]))
	bloomOffset := int64(binary.BigEndian.Uint64(footer[28:36]))
	bloomSize := int64(binary.BigEndian.Uint64(footer[36:44]))

	indexData, err := readBlockAt(f, indexOffset, indexSize)
	if err != nil {
		f.Close()
		return nil, err
	}
	index, err := decodeIndex(indexData)
	if err != nil {
		f.Close()
		return nil, err
	}
	bloomData, err := readBlockAt(f, bloomOffset, bloomSize)
	if err != nil {
		f.Close()
		return nil, err
	}
	bloom, err := decodeBloom(bloomData)
	if err != nil {
		f.Close()
		return nil, err
	}
	return &table{
		f:      f,
		meta:   meta,
		index:  index,
		bloom:  bloom,
		cache:  cache,
		fileNo: meta.Number,
	}, nil
}

func decodeIndex(data []byte) ([]indexEntry, error) {
	var out []indexEntry
	pos := 0
	for pos < len(data) {
		keyLen, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			return nil, fmt.Errorf("%w: bad index key length", ErrCorruption)
		}
		pos += n
		remaining := uint64(len(data) - pos)
		if remaining < keyLen || remaining-keyLen < 16 {
			return nil, fmt.Errorf("%w: truncated index entry", ErrCorruption)
		}
		key := cloneBytes(data[pos : pos+int(keyLen)])
		pos += int(keyLen)
		if len(key) < 8 {
			return nil, fmt.Errorf("%w: short internal key in index", ErrCorruption)
		}
		offset := int64(binary.BigEndian.Uint64(data[pos : pos+8]))
		pos += 8
		size := int64(binary.BigEndian.Uint64(data[pos : pos+8]))
		pos += 8
		out = append(out, indexEntry{lastKey: key, offset: offset, size: size})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: empty index", ErrCorruption)
	}
	return out, nil
}

func (t *table) close() error {
	if t.f == nil {
		return nil
	}
	err := t.f.Close()
	t.f = nil
	return err
}

func (t *table) readBlock(idx indexEntry) ([]byte, error) {
	if data, ok := t.cache.get(t.fileNo, idx.offset); ok {
		return data, nil
	}
	data, err := readBlockAt(t.f, idx.offset, idx.size)
	if err != nil {
		return nil, err
	}
	t.cache.put(t.fileNo, idx.offset, data)
	return data, nil
}

// get 在一个 SSTable 内做点查。
//
// 统计口径：Bloom 否定只算一次“探测”（sstProbes），不算 sstReads/blockReads；
// Bloom 通过后才进入索引与 block 读取，此时 sstReads++，每读一个 block 再
// blockReads++。这样可以把“元数据探测”和“真实块读”分开，避免把 Bloom 的
// 优化效果从读放大里抹掉。
func (t *table) get(lookup []byte, snapshot uint64, rs *readStats) ([]byte, []byte, bool, error) {
	target := userKey(lookup)
	if t.bloom != nil {
		rs.bloomCheck()
		if !t.bloom.mayContain(target) {
			rs.bloomNegative()
			return nil, nil, false, nil
		}
	}
	rs.readSST()
	bi := sort.Search(len(t.index), func(i int) bool {
		return bytes.Compare(userKey(t.index[i].lastKey), target) >= 0
	})
	if bi == len(t.index) {
		return nil, nil, false, nil
	}
	// 点查是“解码后立即使用”，entries 可以复用；迭代器路径不能这样做，
	// 因为它会把 entries 保存到下一次换块。
	bufp := blockEntriesPool.Get().(*[]kvEntry)
	defer func() {
		if cap(*bufp) <= maxPooledBlockEntries {
			blockEntriesPool.Put(bufp)
		}
	}()
	for ; bi < len(t.index); bi++ {
		rs.blockRead()
		data, err := t.readBlock(t.index[bi])
		if err != nil {
			return nil, nil, false, err
		}
		entries, err := decodeBlockTo((*bufp)[:0], data)
		*bufp = entries
		if err != nil {
			return nil, nil, false, err
		}
		for _, e := range entries {
			if compareInternal(e.key, lookup) < 0 {
				continue
			}
			if !bytes.Equal(userKey(e.key), target) {
				return nil, nil, false, nil
			}
			if seqNum(e.key) <= snapshot {
				return e.key, e.value, true, nil
			}
		}
	}
	return nil, nil, false, nil
}

type tableIterator struct {
	t        *table
	blockIdx int
	entries  []kvEntry
	pos      int
	valid    bool
	err      error
}

func (t *table) newIterator() *tableIterator {
	return &tableIterator{t: t, blockIdx: -1}
}

func (it *tableIterator) loadBlock(idx int) {
	if idx < 0 || idx >= len(it.t.index) {
		it.valid = false
		return
	}
	data, err := it.t.readBlock(it.t.index[idx])
	if err != nil {
		it.err = err
		it.valid = false
		return
	}
	entries, err := decodeBlock(data)
	if err != nil {
		it.err = err
		it.valid = false
		return
	}
	it.blockIdx = idx
	it.entries = entries
	it.pos = 0
	it.valid = len(entries) > 0
}

func (it *tableIterator) Seek(key []byte) {
	it.valid = false
	it.err = nil
	target := userKey(key)
	bi := sort.Search(len(it.t.index), func(i int) bool {
		return bytes.Compare(userKey(it.t.index[i].lastKey), target) >= 0
	})
	if bi == len(it.t.index) {
		return
	}
	it.loadBlock(bi)
	for it.valid && compareInternal(it.entries[it.pos].key, key) < 0 {
		it.advance()
	}
}

func (it *tableIterator) advance() {
	if it.pos+1 < len(it.entries) {
		it.pos++
		return
	}
	if it.blockIdx+1 >= len(it.t.index) {
		it.valid = false
		return
	}
	it.loadBlock(it.blockIdx + 1)
}

func (it *tableIterator) Next() {
	if it.valid {
		it.advance()
	}
}

func (it *tableIterator) Valid() bool { return it.valid }
func (it *tableIterator) Key() []byte {
	if !it.valid {
		return nil
	}
	return it.entries[it.pos].key
}
func (it *tableIterator) Value() []byte {
	if !it.valid {
		return nil
	}
	return it.entries[it.pos].value
}
func (it *tableIterator) Err() error   { return it.err }
func (it *tableIterator) Close() error { return nil }
