// Package command 实现命令层：在存储引擎之上做参数校验、TTL 与 CAS 语义。
//
// 本包不感知传输层：internal/resp 产出 Request，internal/server 把它交给
// Handler。M1a 的命令集是 PING/SET/GET/DEL/EXISTS/EXPIRE/TTL；CAS 是 M2.5
// 业务应用（秒杀、分布式锁）依赖的原子原语。
package command

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"shalekv/internal/resp"
	"shalekv/internal/storage"
)

// 命令名。M1a 只承诺这些命令，其他命令返回 unknown command。
const (
	CmdSet    = "SET"
	CmdGet    = "GET"
	CmdDel    = "DEL"
	CmdExists = "EXISTS"
	CmdExpire = "EXPIRE"
	CmdTTL    = "TTL"
	CmdCAS    = "CAS"
	CmdPing   = "PING"
	CmdQuit   = "QUIT"
)

// Request 是一条解码后的命令调用。
type Request struct {
	Name string
	Args [][]byte
}

// Handler 执行 Request 并返回 RESP 回复。协议/命令错误统一编码成 RESP error
// 值，不向调用方抛 Go error，避免服务端把内部错误细节直接断连。
type Handler interface {
	Execute(Request) resp.Value
}

// Executor 是单机命令处理器，背后是本地存储引擎。
type Executor struct {
	engine *storage.Engine
}

var _ Handler = (*Executor)(nil)

// NewExecutor 返回一个由 engine 支撑的 Handler。
func NewExecutor(engine *storage.Engine) *Executor {
	return &Executor{engine: engine}
}

// Execute 分发并执行一条命令。命令名统一转大写，兼容 redis-cli 的大小写输入。
func (e *Executor) Execute(req Request) resp.Value {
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
		return resp.Err(fmt.Sprintf("ERR unknown command '%s'", strings.ToLower(req.Name)))
	}
}

func (e *Executor) ping(args [][]byte) resp.Value {
	switch len(args) {
	case 0:
		return resp.Simple("PONG")
	case 1:
		return resp.Bulk(args[0])
	default:
		return wrongArgs(CmdPing)
	}
}

func (e *Executor) set(args [][]byte) resp.Value {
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
			// 坑点：n * time.Second 可能溢出 int64，先做上限检查再相乘。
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
		err = e.engine.PutWithTTL(key, value, ttl)
	} else {
		err = e.engine.Put(key, value)
	}
	if err != nil {
		return errReply(err)
	}
	return resp.Simple("OK")
}

func (e *Executor) get(args [][]byte) resp.Value {
	if len(args) != 1 {
		return wrongArgs(CmdGet)
	}
	if len(args[0]) == 0 {
		return errEmptyKey
	}
	value, err := e.engine.Get(args[0])
	if errors.Is(err, storage.ErrNotFound) {
		return resp.NullBulk()
	}
	if err != nil {
		return errReply(err)
	}
	return resp.Bulk(value)
}

func (e *Executor) del(args [][]byte) resp.Value {
	if len(args) == 0 {
		return wrongArgs(CmdDel)
	}
	// 使用 DeleteIfExists 而不是 Get+Delete：后者在并发 DEL 同一个 key 时，
	// 两个调用都可能先看到存在、再各自删除并计数，导致返回值偏大。
	var deleted int64
	for _, key := range args {
		if len(key) == 0 {
			return errEmptyKey
		}
		existed, err := e.engine.DeleteIfExists(key)
		if err != nil {
			return errReply(err)
		}
		if existed {
			deleted++
		}
	}
	return resp.Int(deleted)
}

func (e *Executor) exists(args [][]byte) resp.Value {
	if len(args) == 0 {
		return wrongArgs(CmdExists)
	}
	var found int64
	for _, key := range args {
		if len(key) == 0 {
			return errEmptyKey
		}
		_, err := e.engine.Get(key)
		switch {
		case err == nil:
			found++
		case errors.Is(err, storage.ErrNotFound):
			// key 不存在或已过期，不计入 EXISTS 结果。
		default:
			return errReply(err)
		}
	}
	return resp.Int(found)
}

func (e *Executor) expire(args [][]byte) resp.Value {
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
	// 坑点：负数/零按 Redis 语义会删除 key；同时必须做上下界检查，
	// 否则 seconds*time.Second 会溢出成另一个合法时长。
	if seconds > math.MaxInt64/int64(time.Second) || seconds < math.MinInt64/int64(time.Second) {
		return errInvalidExpire
	}
	existed, err := e.engine.Expire(args[0], time.Duration(seconds)*time.Second)
	if err != nil {
		return errReply(err)
	}
	if existed {
		return resp.Int(1)
	}
	return resp.Int(0)
}

func (e *Executor) ttl(args [][]byte) resp.Value {
	if len(args) != 1 {
		return wrongArgs(CmdTTL)
	}
	if len(args[0]) == 0 {
		return errEmptyKey
	}
	ttl, hasExpiry, err := e.engine.TTL(args[0])
	if errors.Is(err, storage.ErrNotFound) {
		return resp.Int(-2)
	}
	if err != nil {
		return errReply(err)
	}
	if !hasExpiry {
		return resp.Int(-1)
	}
	// Redis TTL 返回整数秒。这里向上取整，避免剩余 50ms 时显示 0 造成误解。
	seconds := int64(ttl / time.Second)
	if ttl%time.Second != 0 {
		seconds++
	}
	return resp.Int(seconds)
}

func (e *Executor) cas(args [][]byte) resp.Value {
	if len(args) != 3 {
		return wrongArgs(CmdCAS)
	}
	if len(args[0]) == 0 {
		return errEmptyKey
	}
	var expected []byte
	if string(args[1]) != "-" {
		expected = append([]byte{}, args[1]...)
	}
	// 坑点：lsm.CAS 用 nil value 表示“删除”，而空字符串是合法的写入值。
	// 这里必须构造非 nil 的空切片，否则 CAS 写空值会变成删除。
	value := append([]byte{}, args[2]...)
	ok, err := e.engine.CAS(args[0], expected, value)
	if err != nil {
		return errReply(err)
	}
	if ok {
		return resp.Int(1)
	}
	return resp.Int(0)
}

var (
	errEmptyKey      = resp.Err("ERR key must not be empty")
	errSyntax        = resp.Err("ERR syntax error")
	errInvalidInt    = resp.Err("ERR value is not an integer or out of range")
	errInvalidExpire = resp.Err("ERR invalid expire time")
)

func wrongArgs(name string) resp.Value {
	return resp.Err(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(name)))
}

func errReply(err error) resp.Value {
	return resp.Err("ERR " + err.Error())
}

func parseInt(b []byte) (int64, bool) {
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}
