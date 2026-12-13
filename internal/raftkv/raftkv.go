// Package raftkv 把 storage.Engine 包成 Raft 状态机，提供最小可用的分布式 KV。
//
// 当前边界：
//   - 写：Propose 到 Raft，等待该 log index apply 后返回；
//   - 读：本地状态机读，可能是 stale read；ReadIndex/Lease Read 后置；
//   - 只支持 Put/Delete，TTL/Batch/CAS 需要扩展命令编码。
package raftkv

import (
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
)

const (
	cmdPut    byte = 1
	cmdDelete byte = 2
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
	sm := &stateMachine{engine: engine}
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
	idx, err := kv.node.Propose(encodePut(key, value))
	if err != nil {
		return err
	}
	if err := kv.node.WaitApplied(idx, kv.timeout); err != nil {
		return err
	}
	return kv.sm.Err()
}

// Delete 提交一条删除并等待 apply。
func (kv *KV) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrInvalidKey
	}
	idx, err := kv.node.Propose(encodeDelete(key))
	if err != nil {
		return err
	}
	if err := kv.node.WaitApplied(idx, kv.timeout); err != nil {
		return err
	}
	return kv.sm.Err()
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

// Close 停止 Raft 节点；engine/storage 由调用方关闭。
func (kv *KV) Close() error {
	kv.node.Stop()
	return nil
}

type stateMachine struct {
	engine *storage.Engine
	mu     sync.Mutex
	err    error
}

func (s *stateMachine) Apply(entries []raft.LogEntry) {
	for _, e := range entries {
		if e.Type != raft.EntryNormal || len(e.Data) == 0 {
			continue
		}
		op, key, value, err := decodeCommand(e.Data)
		if err != nil {
			s.setErr(err)
			return
		}
		switch op {
		case cmdPut:
			err = s.engine.Put(key, value)
		case cmdDelete:
			err = s.engine.Delete(key)
		default:
			err = fmt.Errorf("%w: unknown op %d", ErrBadCommand, op)
		}
		if err != nil {
			s.setErr(err)
			return
		}
	}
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

func encodePut(key, value []byte) []byte {
	out := make([]byte, 0, 1+4+len(key)+4+len(value))
	out = append(out, cmdPut)
	out = binary.BigEndian.AppendUint32(out, uint32(len(key)))
	out = append(out, key...)
	out = binary.BigEndian.AppendUint32(out, uint32(len(value)))
	out = append(out, value...)
	return out
}

func encodeDelete(key []byte) []byte {
	out := make([]byte, 0, 1+4+len(key))
	out = append(out, cmdDelete)
	out = binary.BigEndian.AppendUint32(out, uint32(len(key)))
	out = append(out, key...)
	return out
}

func decodeCommand(data []byte) (op byte, key, value []byte, err error) {
	if len(data) < 5 {
		return 0, nil, nil, fmt.Errorf("%w: short command", ErrBadCommand)
	}
	op = data[0]
	keyLen := binary.BigEndian.Uint32(data[1:5])
	if uint64(keyLen) > uint64(len(data)-5) {
		return 0, nil, nil, fmt.Errorf("%w: key length %d", ErrBadCommand, keyLen)
	}
	key = data[5 : 5+keyLen]
	rest := data[5+keyLen:]
	switch op {
	case cmdDelete:
		if len(rest) != 0 {
			return 0, nil, nil, fmt.Errorf("%w: trailing delete bytes", ErrBadCommand)
		}
		return op, key, nil, nil
	case cmdPut:
		if len(rest) < 4 {
			return 0, nil, nil, fmt.Errorf("%w: short put", ErrBadCommand)
		}
		valueLen := binary.BigEndian.Uint32(rest[:4])
		if uint64(valueLen) != uint64(len(rest)-4) {
			return 0, nil, nil, fmt.Errorf("%w: value length %d", ErrBadCommand, valueLen)
		}
		return op, key, rest[4:], nil
	default:
		return 0, nil, nil, fmt.Errorf("%w: unknown op %d", ErrBadCommand, op)
	}
}
