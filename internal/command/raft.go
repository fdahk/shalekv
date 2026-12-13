package command

import (
	"errors"
	"math"
	"strings"
	"time"

	"shalekv/internal/raft"
	"shalekv/internal/resp"
	"shalekv/internal/storage"
)

// RaftKV 是 Raft 模式下命令层需要的能力面。
// 具体实现是 internal/raftkv.KV；这里用接口隔离，便于单测。
type RaftKV interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
	PutWithTTL(key, value []byte, ttl time.Duration) error
	Expire(key []byte, ttl time.Duration) (bool, error)
	TTL(key []byte) (time.Duration, bool, error)
	CAS(key, expected, value []byte, expectMissing bool) (bool, error)
}

// RaftExecutor 是 Raft 模式的命令处理器。
//
// 与单机 Executor 的差异：
//   - SET/DEL/EXPIRE/CAS 走 Raft，follower 返回 not leader；
//   - GET/EXISTS/TTL 读本地状态机，可能是 stale read；
//   - 仍不支持 Batch/MGET 等尚未编码的命令。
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
	case CmdExpire:
		return e.expire(req.Args)
	case CmdTTL:
		return e.ttl(req.Args)
	case CmdCAS:
		return e.cas(req.Args)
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
	key, value := args[0], args[1]
	if len(key) == 0 {
		return errEmptyKey
	}

	var ttl time.Duration
	hasTTL := false
	if rest := args[2:]; len(rest) > 0 {
		if len(rest) != 2 {
			return errSyntax
		}
		n, ok := parseInt(rest[1])
		if !ok || n <= 0 {
			return errInvalidExpire
		}
		switch strings.ToUpper(string(rest[0])) {
		case "EX":
			if n > math.MaxInt64/int64(time.Second) {
				return errInvalidExpire
			}
			ttl = time.Duration(n) * time.Second
		case "PX":
			if n > math.MaxInt64/int64(time.Millisecond) {
				return errInvalidExpire
			}
			ttl = time.Duration(n) * time.Millisecond
		default:
			return errSyntax
		}
		hasTTL = true
	}

	var err error
	if hasTTL {
		err = e.kv.PutWithTTL(key, value, ttl)
	} else {
		err = e.kv.Put(key, value)
	}
	if err != nil {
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

func (e *RaftExecutor) expire(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArgs(CmdExpire)
	}
	if len(args[0]) == 0 {
		return errEmptyKey
	}
	seconds, ok := parseInt(args[1])
	if !ok {
		return errInvalidInt
	}
	if seconds > math.MaxInt64/int64(time.Second) || seconds < math.MinInt64/int64(time.Second) {
		return errInvalidExpire
	}
	existed, err := e.kv.Expire(args[0], time.Duration(seconds)*time.Second)
	if err != nil {
		return raftErrReply(err)
	}
	if existed {
		return resp.Int(1)
	}
	return resp.Int(0)
}

func (e *RaftExecutor) ttl(args [][]byte) resp.Value {
	if len(args) != 1 {
		return wrongArgs(CmdTTL)
	}
	if len(args[0]) == 0 {
		return errEmptyKey
	}
	ttl, hasExpiry, err := e.kv.TTL(args[0])
	if errors.Is(err, storage.ErrNotFound) {
		return resp.Int(-2)
	}
	if err != nil {
		return raftErrReply(err)
	}
	if !hasExpiry {
		return resp.Int(-1)
	}
	seconds := int64(ttl / time.Second)
	if ttl%time.Second != 0 {
		seconds++
	}
	return resp.Int(seconds)
}

func (e *RaftExecutor) cas(args [][]byte) resp.Value {
	if len(args) != 3 {
		return wrongArgs(CmdCAS)
	}
	if len(args[0]) == 0 {
		return errEmptyKey
	}
	expectMissing := string(args[1]) == "-"
	var expected []byte
	if !expectMissing {
		expected = append([]byte{}, args[1]...)
	}
	value := append([]byte{}, args[2]...)
	ok, err := e.kv.CAS(args[0], expected, value, expectMissing)
	if err != nil {
		return raftErrReply(err)
	}
	if ok {
		return resp.Int(1)
	}
	return resp.Int(0)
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
