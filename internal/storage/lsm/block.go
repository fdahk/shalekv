package lsm

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
)

// blockEntriesPool 复用点查路径的 block 解码结果切片。
//
// 边界：tableIterator 会把 entries 保存在迭代器里直到换块，不能复用；
// 只有 table.get 这种“解码后立即用完”的点查路径可以池化。
// entries 里的 key/value 仍然指向 block 数据，不拷贝。
var blockEntriesPool = sync.Pool{
	New: func() any {
		entries := make([]kvEntry, 0, 64)
		return &entries
	},
}

// maxPooledBlockEntries 限制回池的 entries 容量，避免大 block 长期占用内存。
const maxPooledBlockEntries = 2048

type kvEntry struct {
	key   []byte
	value []byte
}

func encodeBlock(entries []kvEntry) []byte {
	return encodeBlockTo(nil, entries)
}

// encodeBlockTo 把 entries 编码到 dst 中，容量足够时复用。
// flush/compaction 的 tableWriter 会为每个输出 block 复用同一块 buffer；
// writeBlock 是同步写，返回后 data 可以安全复用。
func encodeBlockTo(dst []byte, entries []kvEntry) []byte {
	out := dst[:0]
	for _, e := range entries {
		out = binary.AppendUvarint(out, uint64(len(e.key)))
		out = append(out, e.key...)
		out = binary.AppendUvarint(out, uint64(len(e.value)))
		out = append(out, e.value...)
	}
	return out
}

func decodeBlock(data []byte) ([]kvEntry, error) {
	if len(data) == 0 {
		return nil, nil
	}
	// 迭代器会把 entries 保留到下一次换块，不能用池；但可以按 data 长度
	// 预估容量，避免 append 反复扩容。除数 64 是经验值：典型 entry
	// （internal key + value + 长度前缀）在几十字节量级。
	hint := len(data) / 64
	if hint < 8 {
		hint = 8
	}
	entries := make([]kvEntry, 0, hint)
	return decodeBlockTo(entries, data)
}

// decodeBlockTo 把 data 解码到 dst 中，容量足够时复用 dst。
// 返回的 entries 里的 key/value 是 data 的子切片，data 生命周期必须覆盖 entries。
func decodeBlockTo(dst []kvEntry, data []byte) ([]kvEntry, error) {
	entries := dst[:0]
	pos := 0
	for pos < len(data) {
		keyLen, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			return nil, fmt.Errorf("%w: bad block key length", ErrCorruption)
		}
		pos += n
		if uint64(len(data)-pos) < keyLen {
			return nil, fmt.Errorf("%w: truncated block key", ErrCorruption)
		}
		key := data[pos : pos+int(keyLen)]
		pos += int(keyLen)
		if len(key) < 8 {
			return nil, fmt.Errorf("%w: short internal key in block", ErrCorruption)
		}

		valueLen, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			return nil, fmt.Errorf("%w: bad block value length", ErrCorruption)
		}
		pos += n
		if uint64(len(data)-pos) < valueLen {
			return nil, fmt.Errorf("%w: truncated block value", ErrCorruption)
		}
		value := data[pos : pos+int(valueLen)]
		pos += int(valueLen)

		entries = append(entries, kvEntry{key: key, value: value})
	}
	return entries, nil
}

// writeBlock 先写 8 字节头（CRC32C + 长度），再写数据，返回写入字节数。
func writeBlock(w io.Writer, data []byte) (int64, error) {
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[:4], crc32.Checksum(data, castagnoli))
	binary.BigEndian.PutUint32(hdr[4:], uint32(len(data)))
	if err := writeFull(w, hdr[:]); err != nil {
		return 0, err
	}
	if err := writeFull(w, data); err != nil {
		return 0, err
	}
	return int64(8 + len(data)), nil
}

func readBlockAt(r io.ReaderAt, offset, size int64) ([]byte, error) {
	if size < 8 {
		return nil, fmt.Errorf("%w: short block", ErrCorruption)
	}
	var hdr [8]byte
	n, err := r.ReadAt(hdr[:], offset)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if n != len(hdr) {
		return nil, fmt.Errorf("%w: truncated block header", ErrCorruption)
	}
	length := int64(binary.BigEndian.Uint32(hdr[4:]))
	if length < 0 || length+8 != size {
		return nil, fmt.Errorf("%w: block size mismatch", ErrCorruption)
	}
	data := make([]byte, length)
	n, err = r.ReadAt(data, offset+8)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if int64(n) != length {
		return nil, fmt.Errorf("%w: truncated block data", ErrCorruption)
	}
	if crc32.Checksum(data, castagnoli) != binary.BigEndian.Uint32(hdr[:4]) {
		return nil, fmt.Errorf("%w: block checksum mismatch", ErrCorruption)
	}
	return data, nil
}
