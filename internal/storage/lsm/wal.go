package lsm

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// walSyncStats 跨 WAL 轮转累计 group commit 的 sync 请求与实际 fsync 次数。
// 设计点：计数放在 DB 级别、由所有 WAL 共享；单看某个 WAL 会在轮转时丢数据。
type walSyncStats struct {
	requests atomic.Uint64 // syncTo 调用次数（含已满足、轮转/Close 的内部 sync）
	batches  atomic.Uint64 // 实际执行 f.Sync 的次数
}

func (s *walSyncStats) request() {
	if s != nil {
		s.requests.Add(1)
	}
}

func (s *walSyncStats) batch() {
	if s != nil {
		s.batches.Add(1)
	}
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

const maxWALRecordSize = 64 << 20

type wal struct {
	// mu 保护文件句柄、已写入字节数与 closed。append 与 close 互斥，
	// 但 fsync 不持有这把锁，否则 group commit 没有意义。
	mu     sync.Mutex
	f      *os.File
	path   string
	number uint64
	closed bool
	size   uint64 // 已成功写入的字节数，包含每条记录 8B 的 header

	// group commit 协调状态。syncMu 只保护下面的同步状态，不保护文件写。
	// 设计点：append 只拿 mu，sync leader 只拿 syncMu，所以 fsync 期间
	// 其他写仍可继续追加；它们会被合并进下一轮 fsync。
	syncMu   sync.Mutex
	syncCond *sync.Cond
	synced   uint64 // 已确认 fsync 到的逻辑偏移
	syncing  bool   // 当前是否已有 leader 在执行 fsync
	syncErr  error  // fsync 失败后永久记住，避免后续写入“看起来成功”

	// syncWindow 是 leader 在 fsync 前的等待窗口：窗口内新追加的记录会被
	// 合并进本轮 fsync。0 表示立即 fsync。
	syncWindow time.Duration

	// stats 由 DB 持有并跨 WAL 轮转共享；nil 表示不统计（测试可省略）。
	stats *walSyncStats
}

func createWAL(dir string, number uint64) (*wal, error) {
	path := walPath(dir, number)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	w := &wal{f: f, path: path, number: number}
	w.syncCond = sync.NewCond(&w.syncMu)
	return w, nil
}

// append 追加一条记录，返回写入后的逻辑偏移。
//
// 偏移用于 group commit：调用方在释放 writeMu 后调用 syncTo(offset)，
// 只要 synced >= offset 就说明自己的记录已经落盘。
//
// 坑点：如果 header 写成功、payload 写失败，文件里会留下半条记录。
// 这里不推进 size 并返回错误；调用方必须把 DB 标记为不可继续写，
// 否则后续 append 会接在半条记录后面，崩溃恢复时被截断。
func (w *wal) append(payload []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, ErrClosed
	}
	if len(payload) > maxWALRecordSize {
		return 0, fmt.Errorf("lsm: WAL record too large: %d", len(payload))
	}
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[:4], crc32.Checksum(payload, castagnoli))
	binary.BigEndian.PutUint32(hdr[4:], uint32(len(payload)))
	if err := writeFull(w.f, hdr[:]); err != nil {
		return 0, err
	}
	if err := writeFull(w.f, payload); err != nil {
		return 0, err
	}
	w.size += uint64(8 + len(payload))
	return w.size, nil
}

// currentSize 返回当前逻辑大小。sync 前先快照 size：fsync 期间新追加的
// 记录不保证被本轮覆盖，它们的写线程会等下一轮 group commit。
func (w *wal) currentSize() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// syncTo 确保逻辑偏移 offset 之前的数据已经 fsync。
//
// group commit 核心：
//   - 同一时刻只允许一个 leader 调 fsync；
//   - 其他等待者在 syncCond 上睡眠，醒来后重新检查自己的 offset；
//   - leader 快照当前 size 作为 target，fsync 成功后把 synced 推进到 target
//     并广播；
//   - 如果等待者的 offset 大于本轮 target（说明它在 fsync 期间追加），
//     就继续循环，等下一轮或自己成为 leader。
//
// 关键：这里故意不持有 writeMu。写线程在 append 之后、fsync 之前释放
// writeMu，其他写才能继续追加并合并进同一轮 fsync；如果一直持有 writeMu，
// group commit 会退化回逐条 fsync。
func (w *wal) syncTo(offset uint64) error {
	w.stats.request()
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	for {
		if w.syncErr != nil {
			return w.syncErr
		}
		if w.synced >= offset {
			return nil
		}
		if w.closed {
			return ErrClosed
		}
		if w.syncing {
			w.syncCond.Wait()
			continue
		}

		w.syncing = true
		// 释放 syncMu 执行等待/fsync：期间允许其他 syncTo 进来等待，
		// 也允许 close 在 syncCond 上排队（close 不会在 fsync 中途关文件）。
		w.syncMu.Unlock()
		if w.syncWindow > 0 {
			// 窗口用来把“同时到达但还没 append 完”的写也收进本轮 batch；
			// 代价是 leader 自己要多等一个窗口，单写延迟会上升。
			time.Sleep(w.syncWindow)
		}
		target := w.currentSize()
		w.stats.batch()
		err := w.f.Sync()
		w.syncMu.Lock()

		w.syncing = false
		if err != nil {
			w.syncErr = err
		} else if target > w.synced {
			w.synced = target
		}
		w.syncCond.Broadcast()
		// 不直接 return：自己的 offset 可能大于本轮 target，需要再来一轮。
	}
}

// sync 把当前已追加的数据全部同步。轮转、Close、手动 Sync 和后台
// SyncInterval 都走这里，因此它们与并发写共享同一套 group commit 逻辑。
func (w *wal) sync() error {
	return w.syncTo(w.currentSize())
}

// close 关闭 WAL。
//
// 关闭顺序很重要：先等正在进行的 fsync 结束，再标记 closed 并关文件。
// 如果反过来，fsync 可能对已经关闭的 fd 调用，轻则报错，重则写到复用
// 后的 fd 上。等待者会在 closed 之后被广播唤醒：如果 synced 已覆盖它们
// 的 offset 就正常返回，否则得到 ErrClosed。
func (w *wal) close() error {
	w.syncMu.Lock()
	for w.syncing {
		w.syncCond.Wait()
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		w.syncMu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()
	w.syncCond.Broadcast()
	err := w.f.Close()
	w.syncMu.Unlock()
	return err
}

// replayWAL 从 path 读取完整记录，并对每个 payload 调用 fn。
// 末尾写了一半的记录会被截断；如果最后一条记录之前就损坏，则报错。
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

// readWALPayloads 是测试与恢复诊断用的小工具。
func readWALPayloads(path string) ([][]byte, error) {
	var out [][]byte
	_, err := replayWAL(path, func(p []byte) error {
		out = append(out, cloneBytes(p))
		return nil
	})
	return out, err
}
