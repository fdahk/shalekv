package lsm

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

const maxWALRecordSize = 64 << 20

type wal struct {
	mu     sync.Mutex
	f      *os.File
	path   string
	number uint64
	closed bool
}

func createWAL(dir string, number uint64) (*wal, error) {
	path := walPath(dir, number)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &wal{f: f, path: path, number: number}, nil
}

func (w *wal) append(payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if len(payload) > maxWALRecordSize {
		return fmt.Errorf("lsm: WAL record too large: %d", len(payload))
	}
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[:4], crc32.Checksum(payload, castagnoli))
	binary.BigEndian.PutUint32(hdr[4:], uint32(len(payload)))
	if err := writeFull(w.f, hdr[:]); err != nil {
		return err
	}
	return writeFull(w.f, payload)
}

func (w *wal) sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.f.Sync()
}

func (w *wal) close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	return w.f.Close()
}

// replayWAL reads complete records from path and calls fn for each payload.
// A torn tail is truncated. Corruption before the final record is an error.
func replayWAL(path string, fn func([]byte) error) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := stat.Size()
	var offset int64
	var hdr [8]byte
	for offset < size {
		if size-offset < int64(len(hdr)) {
			if err := os.Truncate(path, offset); err != nil {
				return offset, err
			}
			return offset, nil
		}
		if _, err := f.ReadAt(hdr[:], offset); err != nil {
			return offset, err
		}
		length := int64(binary.BigEndian.Uint32(hdr[4:]))
		if length < 0 || length > maxWALRecordSize || offset+8+length > size {
			if err := os.Truncate(path, offset); err != nil {
				return offset, err
			}
			return offset, nil
		}
		data := make([]byte, length)
		if _, err := f.ReadAt(data, offset+8); err != nil {
			if err := os.Truncate(path, offset); err != nil {
				return offset, err
			}
			return offset, nil
		}
		if crc32.Checksum(data, castagnoli) != binary.BigEndian.Uint32(hdr[:4]) {
			if offset+8+length == size {
				if err := os.Truncate(path, offset); err != nil {
					return offset, err
				}
				return offset, nil
			}
			return offset, fmt.Errorf("%w: WAL checksum mismatch at offset %d", ErrCorruption, offset)
		}
		if err := fn(data); err != nil {
			return offset, err
		}
		offset += 8 + length
	}
	return offset, nil
}

// readWALPayloads is a small helper used by tests and recovery diagnostics.
func readWALPayloads(path string) ([][]byte, error) {
	var out [][]byte
	_, err := replayWAL(path, func(p []byte) error {
		out = append(out, cloneBytes(p))
		return nil
	})
	return out, err
}
