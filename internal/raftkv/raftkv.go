// Package raftkv 把 storage.Engine 包成 Raft 状态机，提供分布式 KV。
//
// 当前边界：
//   - 写：Propose 到 Raft，等待该 log index apply 后返回；
//   - 读：本地状态机读，可能是 stale read；ReadIndex/Lease Read 后置；
//   - 支持 Put/Delete/PutWithTTL/Expire/TTL/CAS；Batch 尚未编码。
package raftkv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"shalekv/internal/raft"
	"shalekv/internal/storage"
)

var (
	// ErrInvalidKey 表示空 key。
	ErrInvalidKey = errors.New("raftkv: empty key")
	// ErrBadCommand 表示 Raft 日志中的命令编码非法。
	ErrBadCommand = errors.New("raftkv: bad command")
	// ErrNoResult 表示等待的 apply 结果不存在（通常说明 index 已被清理）。
	ErrNoResult = errors.New("raftkv: apply result unavailable")
	// ErrBadSnapshot 表示快照数据损坏或版本不匹配。
	ErrBadSnapshot = errors.New("raftkv: bad snapshot")
)

const (
	cmdPut    byte = 1
	cmdDelete byte = 2
	cmdPutTTL byte = 3
	cmdExpire byte = 4
	cmdCAS    byte = 5
)

// KV 是 Raft 状态机 + 本地引擎的组合。
type KV struct {
	node    *raft.Raft
	engine  *storage.Engine
	sm      *stateMachine
	timeout time.Duration
}

// New 创建 Raft 节点并把 engine 包成状态机。timeout<=0 时默认 5s。
func New(engine *storage.Engine, cfg raft.Config, st raft.Storage, timeout time.Duration) (*KV, error) {
	if engine == nil {
		return nil, errors.New("raftkv: nil engine")
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	sm := newStateMachine(engine)
	node, err := raft.NewRaft(cfg, st, sm)
	if err != nil {
		return nil, err
	}
	return &KV{node: node, engine: engine, sm: sm, timeout: timeout}, nil
}

// Node 返回底层 Raft 节点，测试/运维用于 Tick/ReadMessages。
func (kv *KV) Node() *raft.Raft { return kv.node }

// Engine 返回本地状态机引擎。
func (kv *KV) Engine() *storage.Engine { return kv.engine }

// Put 提交一条写并等待 apply。
func (kv *KV) Put(key, value []byte) error {
	if len(key) == 0 {
		return ErrInvalidKey
	}
	_, err := kv.propose(encodePut(key, value))
	return err
}

// Delete 提交一条删除并等待 apply。
func (kv *KV) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrInvalidKey
	}
	_, err := kv.propose(encodeDelete(key))
	return err
}

// PutWithTTL 提交带过期时间的写；ttl<=0 等价于 Delete。
func (kv *KV) PutWithTTL(key, value []byte, ttl time.Duration) error {
	if len(key) == 0 {
		return ErrInvalidKey
	}
	if ttl <= 0 {
		return kv.Delete(key)
	}
	_, err := kv.propose(encodePutTTL(key, value, ttl))
	return err
}

// Expire 设置 key 的 TTL；ttl<=0 删除 key。返回 key 是否存在。
func (kv *KV) Expire(key []byte, ttl time.Duration) (bool, error) {
	if len(key) == 0 {
		return false, ErrInvalidKey
	}
	idx, err := kv.propose(encodeExpire(key, ttl))
	if err != nil {
		return false, err
	}
	return kv.sm.result(idx)
}

// CAS 比较并交换；expectMissing 表示 key 必须不存在。
func (kv *KV) CAS(key, expected, value []byte, expectMissing bool) (bool, error) {
	if len(key) == 0 {
		return false, ErrInvalidKey
	}
	idx, err := kv.propose(encodeCAS(key, expected, value, expectMissing))
	if err != nil {
		return false, err
	}
	return kv.sm.result(idx)
}

// TTL 读本地状态机；follower 可能落后。
func (kv *KV) TTL(key []byte) (time.Duration, bool, error) {
	return kv.engine.TTL(key)
}

// Get 读本地状态机。注意：这不是线性一致读，follower 可能落后。
func (kv *KV) Get(key []byte) ([]byte, error) {
	return kv.engine.Get(key)
}

// GetLinearizable 是 leader 上的线性一致读。
//
// 实现方式：先追加 noop 并等待 apply，确保读之前已提交的写都已经进入本地
// 状态机，然后再读。follower 返回 raft.ErrNotLeader；客户端需要把请求路由
// 到 leader。这是正确性优先版本，后续可换成 ReadIndex/Lease Read。
func (kv *KV) GetLinearizable(key []byte) ([]byte, error) {
	if err := kv.node.Barrier(kv.timeout); err != nil {
		return nil, err
	}
	return kv.engine.Get(key)
}

// Snapshot 导出当前状态并压缩 Raft 日志；状态机必须实现 raft.Snapshotter。
func (kv *KV) Snapshot() error {
	return kv.node.Snapshot()
}

// SnapshotIndex 返回最近一次快照覆盖的日志索引。
func (kv *KV) SnapshotIndex() uint64 {
	return kv.node.SnapshotIndex()
}

// Close 停止 Raft 节点；engine/storage 由调用方关闭。
func (kv *KV) Close() error {
	kv.node.Stop()
	return nil
}

func (kv *KV) propose(data []byte) (uint64, error) {
	idx, err := kv.node.Propose(data)
	if err != nil {
		return 0, err
	}
	if err := kv.node.WaitApplied(idx, kv.timeout); err != nil {
		return 0, err
	}
	return idx, kv.sm.Err()
}

type stateMachine struct {
	engine *storage.Engine

	mu      sync.Mutex
	err     error
	results map[uint64]bool
	ttls    map[string]int64 // key -> 绝对过期时间（UnixNano），0 表示无 TTL
}

func newStateMachine(engine *storage.Engine) *stateMachine {
	return &stateMachine{
		engine:  engine,
		results: make(map[uint64]bool),
		ttls:    make(map[string]int64),
	}
}

var _ raft.Snapshotter = (*stateMachine)(nil)

func (s *stateMachine) Apply(entries []raft.LogEntry) {
	for _, e := range entries {
		if e.Type != raft.EntryNormal || len(e.Data) == 0 {
			continue
		}
		cmd, err := decodeCommand(e.Data)
		if err != nil {
			s.setErr(err)
			return
		}
		ok := false
		switch cmd.op {
		case cmdPut:
			err = s.engine.Put(cmd.key, cmd.value)
			if err == nil {
				s.clearTTL(cmd.key)
			}
		case cmdDelete:
			err = s.engine.Delete(cmd.key)
			if err == nil {
				s.clearTTL(cmd.key)
			}
			ok = true
		case cmdPutTTL:
			if cmd.ttl <= 0 {
				err = s.engine.Delete(cmd.key)
				if err == nil {
					s.clearTTL(cmd.key)
				}
			} else {
				err = s.engine.PutWithTTL(cmd.key, cmd.value, cmd.ttl)
				if err == nil {
					s.setTTL(cmd.key, cmd.ttl)
				}
			}
			ok = true
		case cmdExpire:
			ok, err = s.engine.Expire(cmd.key, cmd.ttl)
			if err == nil {
				if ok && cmd.ttl > 0 {
					s.setTTL(cmd.key, cmd.ttl)
				} else {
					s.clearTTL(cmd.key)
				}
			}
		case cmdCAS:
			ok, err = s.engine.CAS(cmd.key, cmd.expected, cmd.value)
			if err == nil && ok {
				s.clearTTL(cmd.key)
			}
		default:
			err = fmt.Errorf("%w: unknown op %d", ErrBadCommand, cmd.op)
		}
		if err != nil {
			s.setErr(err)
			return
		}
		s.record(e.Index, ok)
	}
}

func (s *stateMachine) record(index uint64, ok bool) {
	s.mu.Lock()
	s.results[index] = ok
	// 只保留最近一段结果，避免长期运行无限增长。等待方超时 5s，
	// 正常情况下不会落后 2048 条日志。
	if len(s.results) > 2048 {
		for idx := range s.results {
			if idx+2048 < index {
				delete(s.results, idx)
			}
		}
	}
	s.mu.Unlock()
}

func (s *stateMachine) result(index uint64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return false, s.err
	}
	ok, exists := s.results[index]
	if !exists {
		return false, fmt.Errorf("%w: index %d", ErrNoResult, index)
	}
	return ok, nil
}

func (s *stateMachine) setErr(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *stateMachine) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *stateMachine) setTTL(key []byte, ttl time.Duration) {
	s.mu.Lock()
	s.ttls[string(key)] = time.Now().Add(ttl).UnixNano()
	s.mu.Unlock()
}

func (s *stateMachine) clearTTL(key []byte) {
	s.mu.Lock()
	delete(s.ttls, string(key))
	s.mu.Unlock()
}

func (s *stateMachine) expireAt(key []byte) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ttls[string(key)]
}

const snapshotMagic = "RKVSNAP1"

// Snapshot 导出一致性快照：key/value + 绝对过期时间。
// 只记录 TTL 绝对值，恢复时换算成剩余时长，避免节点间时钟偏差被放大。
func (s *stateMachine) Snapshot() ([]byte, error) {
	snap, err := s.engine.NewSnapshot()
	if err != nil {
		return nil, err
	}
	defer snap.Close()
	it, err := snap.NewIterator(nil, nil)
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var buf bytes.Buffer
	buf.WriteString(snapshotMagic)
	now := time.Now().UnixNano()
	for it.Valid() {
		key := append([]byte(nil), it.Key()...)
		value := append([]byte(nil), it.Value()...)
		expireAt := s.expireAt(key)
		if expireAt != 0 && expireAt <= now {
			it.Next()
			continue
		}
		buf.Write(binary.BigEndian.AppendUint32(nil, uint32(len(key))))
		buf.Write(key)
		buf.Write(binary.BigEndian.AppendUint32(nil, uint32(len(value))))
		buf.Write(value)
		buf.Write(binary.BigEndian.AppendUint64(nil, uint64(expireAt)))
		it.Next()
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	buf.Write(binary.BigEndian.AppendUint32(nil, ^uint32(0)))
	return buf.Bytes(), nil
}

// Restore 用快照覆盖本地状态机；先清空旧 key，避免删除过的 key 复活。
func (s *stateMachine) Restore(data []byte) error {
	if !bytes.HasPrefix(data, []byte(snapshotMagic)) {
		return fmt.Errorf("%w: magic", ErrBadSnapshot)
	}
	it, err := s.engine.Scan(nil, nil)
	if err != nil {
		return err
	}
	var keys [][]byte
	for it.Valid() {
		keys = append(keys, append([]byte(nil), it.Key()...))
		it.Next()
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		return err
	}
	if err := it.Close(); err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.engine.Delete(key); err != nil {
			return err
		}
	}

	ttls := make(map[string]int64)
	rest := data[len(snapshotMagic):]
	now := time.Now().UnixNano()
	for {
		if len(rest) < 4 {
			return fmt.Errorf("%w: truncated", ErrBadSnapshot)
		}
		if binary.BigEndian.Uint32(rest[:4]) == ^uint32(0) {
			rest = rest[4:]
			break
		}
		key, next, err := readBytes(rest)
		if err != nil {
			return fmt.Errorf("%w: key", ErrBadSnapshot)
		}
		value, next2, err := readBytes(next)
		if err != nil {
			return fmt.Errorf("%w: value", ErrBadSnapshot)
		}
		if len(next2) < 8 {
			return fmt.Errorf("%w: ttl", ErrBadSnapshot)
		}
		expireAt := int64(binary.BigEndian.Uint64(next2[:8]))
		rest = next2[8:]
		if expireAt != 0 && expireAt <= now {
			continue
		}
		if expireAt != 0 {
			err = s.engine.PutWithTTL(key, value, time.Until(time.Unix(0, expireAt)))
			if err == nil {
				ttls[string(key)] = expireAt
			}
		} else {
			err = s.engine.Put(key, value)
		}
		if err != nil {
			return err
		}
	}
	if len(rest) != 0 {
		return fmt.Errorf("%w: trailing bytes", ErrBadSnapshot)
	}
	s.mu.Lock()
	s.ttls = ttls
	s.results = make(map[uint64]bool)
	s.mu.Unlock()
	return nil
}

// command 是 Raft 日志中的命令。expected/expectMissing 只用于 CAS。
type command struct {
	op            byte
	key           []byte
	value         []byte
	expected      []byte
	expectMissing bool
	ttl           time.Duration
}

func encodePut(key, value []byte) []byte {
	out := encodeHeader(cmdPut, key)
	return appendBytes(out, value)
}

func encodeDelete(key []byte) []byte {
	return encodeHeader(cmdDelete, key)
}

func encodePutTTL(key, value []byte, ttl time.Duration) []byte {
	out := encodeHeader(cmdPutTTL, key)
	out = appendBytes(out, value)
	return binary.BigEndian.AppendUint64(out, uint64(ttl))
}

func encodeExpire(key []byte, ttl time.Duration) []byte {
	out := encodeHeader(cmdExpire, key)
	return binary.BigEndian.AppendUint64(out, uint64(ttl))
}

func encodeCAS(key, expected, value []byte, expectMissing bool) []byte {
	out := encodeHeader(cmdCAS, key)
	if expectMissing {
		out = binary.BigEndian.AppendUint32(out, ^uint32(0))
	} else {
		out = appendBytes(out, expected)
	}
	return appendBytes(out, value)
}

func encodeHeader(op byte, key []byte) []byte {
	out := make([]byte, 0, 5+len(key))
	out = append(out, op)
	out = binary.BigEndian.AppendUint32(out, uint32(len(key)))
	return append(out, key...)
}

func appendBytes(out, b []byte) []byte {
	out = binary.BigEndian.AppendUint32(out, uint32(len(b)))
	return append(out, b...)
}

func decodeCommand(data []byte) (command, error) {
	if len(data) < 5 {
		return command{}, fmt.Errorf("%w: short command", ErrBadCommand)
	}
	cmd := command{op: data[0]}
	keyLen := binary.BigEndian.Uint32(data[1:5])
	if uint64(keyLen) > uint64(len(data)-5) {
		return command{}, fmt.Errorf("%w: key length %d", ErrBadCommand, keyLen)
	}
	cmd.key = data[5 : 5+keyLen]
	rest := data[5+keyLen:]

	switch cmd.op {
	case cmdDelete:
		if len(rest) != 0 {
			return command{}, fmt.Errorf("%w: trailing delete bytes", ErrBadCommand)
		}
	case cmdPut:
		value, tail, err := readBytes(rest)
		if err != nil || len(tail) != 0 {
			return command{}, fmt.Errorf("%w: bad put", ErrBadCommand)
		}
		cmd.value = value
	case cmdPutTTL:
		value, tail, err := readBytes(rest)
		if err != nil || len(tail) != 8 {
			return command{}, fmt.Errorf("%w: bad putttl", ErrBadCommand)
		}
		cmd.value = value
		cmd.ttl = time.Duration(int64(binary.BigEndian.Uint64(tail)))
	case cmdExpire:
		if len(rest) != 8 {
			return command{}, fmt.Errorf("%w: bad expire", ErrBadCommand)
		}
		cmd.ttl = time.Duration(int64(binary.BigEndian.Uint64(rest)))
	case cmdCAS:
		expected, tail, err := readCASExpected(rest)
		if err != nil {
			return command{}, err
		}
		value, tail, err := readBytes(tail)
		if err != nil || len(tail) != 0 {
			return command{}, fmt.Errorf("%w: bad cas", ErrBadCommand)
		}
		cmd.expected = expected
		cmd.expectMissing = expected == nil
		cmd.value = value
	default:
		return command{}, fmt.Errorf("%w: unknown op %d", ErrBadCommand, cmd.op)
	}
	return cmd, nil
}

func readBytes(data []byte) ([]byte, []byte, error) {
	if len(data) < 4 {
		return nil, nil, fmt.Errorf("%w: short length", ErrBadCommand)
	}
	n := binary.BigEndian.Uint32(data[:4])
	if uint64(n) > uint64(len(data)-4) {
		return nil, nil, fmt.Errorf("%w: length %d", ErrBadCommand, n)
	}
	return data[4 : 4+n], data[4+n:], nil
}

// readCASExpected 用 0xffffffff 表示“key 必须不存在”。
func readCASExpected(data []byte) ([]byte, []byte, error) {
	if len(data) < 4 {
		return nil, nil, fmt.Errorf("%w: short cas expected", ErrBadCommand)
	}
	n := binary.BigEndian.Uint32(data[:4])
	if n == ^uint32(0) {
		return nil, data[4:], nil
	}
	return readBytes(data)
}
