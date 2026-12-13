package command

import (
	"errors"
	"strings"

	"shalekv/internal/raft"
	"shalekv/internal/resp"
	"shalekv/internal/storage"
)

// RaftKV 是 Raft 模式下命令层需要的最小能力面。
// 具体实现是 internal/raftkv.KV；这里用接口隔离，便于单测。
type RaftKV interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
}

// RaftExecutor 是 Raft 模式的命令处理器。
//
// 与单机 Executor 的差异：
//   - SET/DEL 走 Raft，follower 返回 not leader；
//   - GET/EXISTS 读本地状态机，可能是 stale read；
//   - TTL/EXPIRE/CAS 尚未进入 Raft 命令编码，直接返回不支持。
type RaftExecutor struct {
	kv RaftKV
}

var _ Handler = (*RaftExecutor)(nil)

// NewRaftExecutor 返回由 Raft KV 支撑的 Handler。
func NewRaftExecutor(kv RaftKV) *RaftExecutor {
	return &RaftExecutor{kv: kv}
}

func (e *RaftExecutor) Execute(req Request) resp.Value {
	name := strings.ToUpper(req.Name)
	switch name {
	case CmdPing:
		return e.ping(req.Args)
	case CmdSet:
		return e.set(req.Args)
	case CmdGet:
		return e.get(req.Args)
	case CmdDel:
		return e.del(req.Args)
	case CmdExists:
		return e.exists(req.Args)
	case CmdExpire, CmdTTL, CmdCAS:
		return resp.Err("ERR command is not supported in raft mode")
	case CmdQuit:
		return resp.Simple("OK")
	default:
		return resp.Err("ERR unknown command '" + strings.ToLower(req.Name) + "'")
	}
}

func (e *RaftExecutor) ping(args [][]byte) resp.Value {
	switch len(args) {
	case 0:
		return resp.Simple("PONG")
	case 1:
		return resp.Bulk(args[0])
	default:
		return wrongArgs(CmdPing)
	}
}

func (e *RaftExecutor) set(args [][]byte) resp.Value {
	if len(args) < 2 {
		return wrongArgs(CmdSet)
	}
	if len(args) > 2 {
		// TTL 需要扩展 Raft 命令编码；先明确拒绝，避免静默忽略 EX/PX。
		return resp.Err("ERR TTL is not supported in raft mode")
	}
	key, value := args[0], args[1]
	if len(key) == 0 {
		return errEmptyKey
	}
	if err := e.kv.Put(key, value); err != nil {
		return raftErrReply(err)
	}
	return resp.Simple("OK")
}

func (e *RaftExecutor) get(args [][]byte) resp.Value {
	if len(args) != 1 {
		return wrongArgs(CmdGet)
	}
	if len(args[0]) == 0 {
		return errEmptyKey
	}
	value, err := e.kv.Get(args[0])
	if errors.Is(err, storage.ErrNotFound) {
		return resp.NullBulk()
	}
	if err != nil {
		return raftErrReply(err)
	}
	return resp.Bulk(value)
}

func (e *RaftExecutor) del(args [][]byte) resp.Value {
	if len(args) == 0 {
		return wrongArgs(CmdDel)
	}
	var deleted int64
	for _, key := range args {
		if len(key) == 0 {
			return errEmptyKey
		}
		// raftkv 的 Delete 不返回是否存在；先本地读一次，尽量贴近 Redis 语义。
		// 并发下仍可能多计数，后续应让状态机返回 apply 结果。
		_, err := e.kv.Get(key)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return raftErrReply(err)
		}
		if err := e.kv.Delete(key); err != nil {
			return raftErrReply(err)
		}
		deleted++
	}
	return resp.Int(deleted)
}

func (e *RaftExecutor) exists(args [][]byte) resp.Value {
	if len(args) == 0 {
		return wrongArgs(CmdExists)
	}
	var found int64
	for _, key := range args {
		if len(key) == 0 {
			return errEmptyKey
		}
		_, err := e.kv.Get(key)
		switch {
		case err == nil:
			found++
		case errors.Is(err, storage.ErrNotFound):
		default:
			return raftErrReply(err)
		}
	}
	return resp.Int(found)
}

func raftErrReply(err error) resp.Value {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return resp.Err("ERR not leader; connect to the leader")
	case errors.Is(err, raft.ErrTimeout):
		return resp.Err("ERR raft timeout")
	default:
		return errReply(err)
	}
}
