package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var (
	// ErrCompacted 表示请求的日志已经被快照/截断丢弃。
	ErrCompacted = errors.New("raft: log compacted")
	// ErrUnavailable 表示请求的日志下标超出当前日志范围。
	ErrUnavailable = errors.New("raft: log unavailable")
	// ErrCorruptLog 表示日志文件在有效记录中间出现损坏。
	ErrCorruptLog = errors.New("raft: corrupt log")
)

// Storage 是 Raft 需要的持久化边界。
//
// 契约：Append/Truncate/SaveHardState/SaveSnapshot 返回前必须已经 fsync。
// 否则崩溃后可能选出一个日志更旧的 leader，或者重复投票。
type Storage interface {
	LogStore

	SaveHardState(HardState) error
	LoadHardState() (HardState, error)
	SaveSnapshot(Snapshot) error
	LoadSnapshot() (Snapshot, error)
	SaveConfig(peers []uint64) error
	LoadConfig() ([]uint64, error)
	Close() error
}

// DiskStorage 是 Storage 的文件实现。
//
// 日志格式：[4B payload 长度][4B CRC32C][payload JSON]。
// HardState 用临时文件 + rename + 目录 fsync 原子替换。
//
// 这是教学实现：日志截断会重写整个文件，适合正确性验证，不适合超大日志。
type DiskStorage struct {
	mu           sync.Mutex
	dir          string
	logPath      string
	hardPath     string
	snapshotPath string
	configPath   string
	f            *os.File
	entries      []LogEntry
	size         int64 // 日志文件中有效字节数
	snapIndex    uint64
	snapTerm     uint64
	snapData     []byte
}

var _ Storage = (*DiskStorage)(nil)

// OpenStorage 打开（或创建）dir 下的 Raft 持久化状态。
func OpenStorage(dir string) (*DiskStorage, error) {
	if dir == "" {
		return nil, fmt.Errorf("raft: empty storage dir")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &DiskStorage{
		dir:          dir,
		logPath:      filepath.Join(dir, "raft.log"),
		hardPath:     filepath.Join(dir, "raft.hardstate"),
		snapshotPath: filepath.Join(dir, "raft.snapshot"),
		configPath:   filepath.Join(dir, "raft.config"),
	}
	if err := s.loadSnapshotLocked(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	s.f = f
	if err := s.loadLog(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return s, nil
}

// loadLog 读取完整记录，遇到半条/CRC 错误的尾部就截断到最后一条好记录。
// 坑点：如果是中间记录损坏，继续截断会静默丢数据；这里只允许“尾部损坏”，
// 否则返回 ErrCorruptLog。
func (s *DiskStorage) loadLog() error {
	if _, err := s.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	var entries []LogEntry
	var good int64
	var hdr [8]byte
	for {
		n, err := io.ReadFull(s.f, hdr[:])
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
		length := binary.BigEndian.Uint32(hdr[0:4])
		sum := binary.BigEndian.Uint32(hdr[4:8])
		if length == 0 || length > 64<<20 {
			if s.hasRemaining() {
				return fmt.Errorf("%w: invalid record length %d", ErrCorruptLog, length)
			}
			break
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(s.f, payload); err != nil {
			break
		}
		if crc32.Checksum(payload, castagnoli) != sum {
			if s.hasRemaining() {
				return fmt.Errorf("%w: crc mismatch at index %d", ErrCorruptLog, len(entries)+1)
			}
			break
		}
		var e LogEntry
		if err := json.Unmarshal(payload, &e); err != nil {
			if s.hasRemaining() {
				return fmt.Errorf("%w: decode index %d: %v", ErrCorruptLog, len(entries)+1, err)
			}
			break
		}
		// 记录必须连续；出现空洞说明写了坏数据，不能静默继续。
		if len(entries) > 0 && e.Index != entries[len(entries)-1].Index+1 {
			return fmt.Errorf("%w: gap at index %d", ErrCorruptLog, e.Index)
		}
		entries = append(entries, e)
		good += int64(n) + int64(length)
	}
	// 快照落盘后、日志压缩前崩溃时，日志里可能还留着 <= snapshot.Index 的
	// 旧条目；打开时直接丢弃，并校验剩余条目与快照首尾相接。
	if s.snapIndex > 0 {
		drop := 0
		for drop < len(entries) && entries[drop].Index <= s.snapIndex {
			drop++
		}
		entries = entries[drop:]
		if len(entries) > 0 && entries[0].Index != s.snapIndex+1 {
			return fmt.Errorf("%w: log starts at %d after snapshot %d", ErrCorruptLog, entries[0].Index, s.snapIndex)
		}
	}
	s.entries = entries
	s.size = good
	if err := s.f.Truncate(good); err != nil {
		return err
	}
	if _, err := s.f.Seek(good, io.SeekStart); err != nil {
		return err
	}
	return nil
}

// hasRemaining 判断坏记录之后是否还有数据。有数据说明不是尾部半条记录，
// 而是中间损坏，必须报错而不是静默截断。
func (s *DiskStorage) hasRemaining() bool {
	var b [1]byte
	n, _ := s.f.Read(b[:])
	if n > 0 {
		_, _ = s.f.Seek(-1, io.SeekCurrent)
		return true
	}
	return false
}

func (s *DiskStorage) FirstIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) == 0 {
		return s.snapIndex + 1, nil
	}
	return s.entries[0].Index, nil
}

func (s *DiskStorage) LastIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) == 0 {
		return s.snapIndex, nil
	}
	return s.entries[len(s.entries)-1].Index, nil
}

func (s *DiskStorage) Term(index uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index == 0 {
		return 0, nil
	}
	if s.snapIndex > 0 && index == s.snapIndex {
		return s.snapTerm, nil
	}
	if index < s.snapIndex {
		return 0, ErrCompacted
	}
	if len(s.entries) == 0 {
		return 0, ErrUnavailable
	}
	first := s.entries[0].Index
	last := s.entries[len(s.entries)-1].Index
	if index < first {
		return 0, ErrCompacted
	}
	if index > last {
		return 0, ErrUnavailable
	}
	return s.entries[index-first].Term, nil
}

func (s *DiskStorage) Entries(lo, hi uint64) ([]LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo >= hi {
		return nil, nil
	}
	if s.snapIndex > 0 && lo <= s.snapIndex {
		return nil, ErrCompacted
	}
	if len(s.entries) == 0 {
		return nil, ErrUnavailable
	}
	first := s.entries[0].Index
	last := s.entries[len(s.entries)-1].Index
	if lo < first {
		return nil, ErrCompacted
	}
	if hi > last+1 {
		hi = last + 1
	}
	if lo >= hi {
		return nil, nil
	}
	out := make([]LogEntry, hi-lo)
	copy(out, s.entries[lo-first:hi-first])
	return out, nil
}

// Append 追加连续日志。若 first.Index 落在现有日志范围内，先截断冲突后缀；
// 这与 Raft 的“发现冲突就删除旧条目”语义一致。
func (s *DiskStorage) Append(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	first := entries[0].Index
	if first == 0 {
		return fmt.Errorf("raft: log index 0 is reserved")
	}
	if first <= s.snapIndex {
		return fmt.Errorf("%w: append at %d <= snapshot %d", ErrCompacted, first, s.snapIndex)
	}
	if len(s.entries) > 0 && first <= s.entries[len(s.entries)-1].Index {
		if err := s.truncateLocked(first); err != nil {
			return err
		}
	}
	if len(s.entries) > 0 {
		want := s.entries[len(s.entries)-1].Index + 1
		if first != want {
			return fmt.Errorf("raft: append starts at %d, want %d", first, want)
		}
	} else if first != s.snapIndex+1 {
		return fmt.Errorf("raft: first log index must be %d, got %d", s.snapIndex+1, first)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("raft: non-contiguous append at index %d", entries[i].Index)
		}
	}

	before := s.size
	for _, e := range entries {
		n, err := s.appendRecordLocked(e)
		if err != nil {
			// 半写失败必须回滚到旧长度，避免后续记录接在坏记录后面。
			_ = s.f.Truncate(before)
			_, _ = s.f.Seek(before, io.SeekStart)
			s.size = before
			return err
		}
		s.size += n
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	s.entries = append(s.entries, entries...)
	return nil
}

func (s *DiskStorage) appendRecordLocked(e LogEntry) (int64, error) {
	payload, err := json.Marshal(e)
	if err != nil {
		return 0, err
	}
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, castagnoli))
	if err := writeFull(s.f, hdr[:]); err != nil {
		return 0, err
	}
	if err := writeFull(s.f, payload); err != nil {
		return 0, err
	}
	return int64(len(hdr) + len(payload)), nil
}

// Truncate 删除 index 及之后的日志。返回后截断必须已经持久化。
func (s *DiskStorage) Truncate(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.truncateLocked(index)
}

func (s *DiskStorage) truncateLocked(index uint64) error {
	if len(s.entries) == 0 {
		return nil
	}
	first := s.entries[0].Index
	if index <= first {
		s.entries = nil
		return s.rewriteLocked(nil)
	}
	keep := index - first
	if keep >= uint64(len(s.entries)) {
		return nil
	}
	s.entries = s.entries[:keep]
	return s.rewriteLocked(s.entries)
}

// rewriteLocked 用临时文件 + rename + 目录 fsync 重写日志。
// 坑点：只 rename 不 fsync 目录，崩溃后可能看不到新文件。
func (s *DiskStorage) rewriteLocked(entries []LogEntry) error {
	tmp := s.logPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	var size int64
	for _, e := range entries {
		payload, err := json.Marshal(e)
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
		var hdr [8]byte
		binary.BigEndian.PutUint32(hdr[0:4], uint32(len(payload)))
		binary.BigEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, castagnoli))
		if err := writeFull(f, hdr[:]); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
		if err := writeFull(f, payload); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
		size += int64(len(hdr) + len(payload))
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.logPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := syncDir(s.dir); err != nil {
		return err
	}
	_ = s.f.Close()
	nf, err := os.OpenFile(s.logPath, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := nf.Seek(size, io.SeekStart); err != nil {
		_ = nf.Close()
		return err
	}
	s.f = nf
	s.size = size
	return nil
}

// SaveSnapshot 原子写快照，然后丢弃 <= snap.Index 的日志。
//
// 顺序很重要：先落快照、再压缩日志。反过来的话，崩溃后可能既没有快照、
// 日志又被删了，状态机无法恢复。
func (s *DiskStorage) SaveSnapshot(snap Snapshot) error {
	if snap.Index == 0 {
		return errors.New("raft: snapshot index must be non-zero")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if snap.Index < s.snapIndex {
		return fmt.Errorf("raft: snapshot index %d older than %d", snap.Index, s.snapIndex)
	}
	if err := s.writeSnapshotLocked(snap); err != nil {
		return err
	}
	s.snapIndex = snap.Index
	s.snapTerm = snap.Term
	s.snapData = append([]byte(nil), snap.Data...)
	return s.compactLocked(snap.Index)
}

// LoadSnapshot 返回当前快照；没有快照时返回零值。
func (s *DiskStorage) LoadSnapshot() (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snapIndex == 0 {
		return Snapshot{}, nil
	}
	return Snapshot{Index: s.snapIndex, Term: s.snapTerm, Data: append([]byte(nil), s.snapData...)}, nil
}

const snapshotMagic = "SHSNAP01"

func (s *DiskStorage) writeSnapshotLocked(snap Snapshot) error {
	header := make([]byte, 8+8+8+8)
	copy(header[0:8], snapshotMagic)
	binary.BigEndian.PutUint64(header[8:16], snap.Index)
	binary.BigEndian.PutUint64(header[16:24], snap.Term)
	binary.BigEndian.PutUint64(header[24:32], uint64(len(snap.Data)))

	tmp := s.snapshotPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := writeFull(f, header); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := writeFull(f, snap.Data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	sum := crc32.New(castagnoli)
	_, _ = sum.Write(header)
	_, _ = sum.Write(snap.Data)
	var tail [4]byte
	binary.BigEndian.PutUint32(tail[:], sum.Sum32())
	if err := writeFull(f, tail[:]); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.snapshotPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(s.dir)
}

func (s *DiskStorage) loadSnapshotLocked() error {
	snap, err := readSnapshotFile(s.snapshotPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	s.snapIndex = snap.Index
	s.snapTerm = snap.Term
	s.snapData = snap.Data
	return nil
}

func readSnapshotFile(path string) (Snapshot, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Snapshot{}, err
	}
	if len(raw) < 8+8+8+8+4 {
		return Snapshot{}, fmt.Errorf("%w: short snapshot", ErrCorruptLog)
	}
	if string(raw[0:8]) != snapshotMagic {
		return Snapshot{}, fmt.Errorf("%w: bad snapshot magic", ErrCorruptLog)
	}
	index := binary.BigEndian.Uint64(raw[8:16])
	term := binary.BigEndian.Uint64(raw[16:24])
	n := binary.BigEndian.Uint64(raw[24:32])
	if index == 0 {
		return Snapshot{}, fmt.Errorf("%w: snapshot index 0", ErrCorruptLog)
	}
	if n > uint64(len(raw)-32-4) {
		return Snapshot{}, fmt.Errorf("%w: snapshot length %d", ErrCorruptLog, n)
	}
	payload := raw[32 : 32+n]
	sum := crc32.Checksum(raw[:32+n], castagnoli)
	want := binary.BigEndian.Uint32(raw[32+n : 36+n])
	if sum != want {
		return Snapshot{}, fmt.Errorf("%w: snapshot crc", ErrCorruptLog)
	}
	return Snapshot{Index: index, Term: term, Data: append([]byte(nil), payload...)}, nil
}

// compactLocked 保留 index 之后的日志，丢弃 <= index 的旧条目。
func (s *DiskStorage) compactLocked(index uint64) error {
	if len(s.entries) == 0 {
		return nil
	}
	drop := 0
	for drop < len(s.entries) && s.entries[drop].Index <= index {
		drop++
	}
	if drop == 0 {
		return nil
	}
	s.entries = s.entries[drop:]
	return s.rewriteLocked(s.entries)
}

// SaveConfig 原子持久化成员列表。成员变更必须与日志提交一起生效，
// 重启时优先读这里；若文件落后，已提交的 ConfChange 会在启动重放时修正。
func (s *DiskStorage) SaveConfig(peers []uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	payload, err := json.Marshal(struct {
		Peers []uint64 `json:"peers"`
	}{Peers: peers})
	if err != nil {
		return err
	}
	return writeFileAtomic(s.configPath, payload, s.dir)
}

// LoadConfig 返回持久化的成员列表；没有配置时返回 nil。
func (s *DiskStorage) LoadConfig() ([]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	payload, err := os.ReadFile(s.configPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var cfg struct {
		Peers []uint64 `json:"peers"`
	}
	if err := json.Unmarshal(payload, &cfg); err != nil {
		return nil, fmt.Errorf("%w: config: %v", ErrCorruptLog, err)
	}
	return cfg.Peers, nil
}

func writeFileAtomic(path string, payload []byte, dir string) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := writeFull(f, payload); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(dir)
}

// SaveHardState 原子写 HardState。必须先于任何依赖它的消息发送。
func (s *DiskStorage) SaveHardState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	payload, err := json.Marshal(hs)
	if err != nil {
		return err
	}
	tmp := s.hardPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := writeFull(f, payload); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.hardPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(s.dir)
}

func (s *DiskStorage) LoadHardState() (HardState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	payload, err := os.ReadFile(s.hardPath)
	if errors.Is(err, os.ErrNotExist) {
		return HardState{}, nil
	}
	if err != nil {
		return HardState{}, err
	}
	var hs HardState
	if err := json.Unmarshal(payload, &hs); err != nil {
		return HardState{}, fmt.Errorf("%w: hardstate: %v", ErrCorruptLog, err)
	}
	return hs, nil
}

func (s *DiskStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func writeFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		p = p[n:]
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
