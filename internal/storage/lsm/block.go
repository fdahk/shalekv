package lsm

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

type kvEntry struct {
	key   []byte
	value []byte
}

func encodeBlock(entries []kvEntry) []byte {
	var out []byte
	for _, e := range entries {
		out = binary.AppendUvarint(out, uint64(len(e.key)))
		out = append(out, e.key...)
		out = binary.AppendUvarint(out, uint64(len(e.value)))
		out = append(out, e.value...)
	}
	return out
}

func decodeBlock(data []byte) ([]kvEntry, error) {
	var entries []kvEntry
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

// writeBlock writes an 8-byte header (CRC32C + length) followed by data and
// returns the number of bytes written.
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
