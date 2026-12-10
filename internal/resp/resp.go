package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// 协议上限：所有长度都来自不可信输入，必须在分配内存前做边界检查。
// 这些值故意比 Redis 默认值小：shalekv 是教学引擎，不需要承受公网流量。
const (
	MaxInlineSize = 64 << 10
	MaxBulkSize   = 64 << 20
	MaxArrayLen   = 1 << 20
	maxDepth      = 64
)

// ErrProtocol 表示 RESP 输入格式错误。服务端应把错误回给客户端并关闭连接，
// 因为此时无法可靠地重新对齐协议流。
var ErrProtocol = errors.New("resp: protocol error")

func protoError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...))
}

var crlf = []byte("\r\n")

// Type 是 RESP 值的类型字节。
type Type byte

const (
	TypeSimpleString Type = '+'
	TypeError        Type = '-'
	TypeInteger      Type = ':'
	TypeBulkString   Type = '$'
	TypeArray        Type = '*'
)

// Value 是一个解码后的 RESP 值。具体哪个字段有意义由 Type 决定：
// Str/Int/Array 三选一；Null 表示 null bulk string 或 null array。
type Value struct {
	Type  Type
	Str   string
	Int   int64
	Array []Value
	Null  bool
}

// Command 是一条解码后的请求：argv[0] 是命令名。
type Command [][]byte

// Simple 返回一个 simple string 回复。
func Simple(s string) Value { return Value{Type: TypeSimpleString, Str: s} }

// Err 返回一个 error 回复。调用方负责决定是否加 "ERR " 前缀。
func Err(msg string) Value { return Value{Type: TypeError, Str: msg} }

// Int 返回一个 integer 回复。
func Int(n int64) Value { return Value{Type: TypeInteger, Int: n} }

// Bulk 返回一个 bulk string 回复。
func Bulk(b []byte) Value { return Value{Type: TypeBulkString, Str: string(b)} }

// NullBulk 返回一个 null bulk string 回复。
func NullBulk() Value { return Value{Type: TypeBulkString, Null: true} }

// Array 返回一个 array 回复。空调用返回非 nil 的空切片，这样“编码后再解码”
// 的空数组与原始值 DeepEqual 相等，测试不会因为 nil/empty 差异误报。
func Array(vals ...Value) Value {
	if vals == nil {
		vals = []Value{}
	}
	return Value{Type: TypeArray, Array: vals}
}

// DecodeValue 读取一个任意类型的 RESP 值。
func DecodeValue(r *bufio.Reader) (Value, error) {
	return decodeValue(r, 0)
}

func decodeValue(r *bufio.Reader, depth int) (Value, error) {
	if depth > maxDepth {
		return Value{}, protoError("nesting exceeds %d levels", maxDepth)
	}
	prefix, err := r.ReadByte()
	if err != nil {
		return Value{}, err
	}
	switch prefix {
	case byte(TypeSimpleString), byte(TypeError):
		line, err := readLine(r, MaxInlineSize, true)
		if err != nil {
			return Value{}, err
		}
		return Value{Type: Type(prefix), Str: string(line)}, nil
	case byte(TypeInteger):
		line, err := readLine(r, MaxInlineSize, true)
		if err != nil {
			return Value{}, err
		}
		n, err := parseInteger(line)
		if err != nil {
			return Value{}, err
		}
		return Int(n), nil
	case byte(TypeBulkString):
		line, err := readLine(r, MaxInlineSize, true)
		if err != nil {
			return Value{}, err
		}
		n, err := parseInteger(line)
		if err != nil {
			return Value{}, err
		}
		if n == -1 {
			return NullBulk(), nil
		}
		if n < 0 || n > MaxBulkSize {
			return Value{}, protoError("bulk length %d out of range", n)
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return Value{}, err
		}
		terminator, err := readLine(r, 2, true)
		if err != nil {
			return Value{}, err
		}
		if len(terminator) != 0 {
			return Value{}, protoError("bulk string is not followed by CRLF")
		}
		return Bulk(payload), nil
	case byte(TypeArray):
		line, err := readLine(r, MaxInlineSize, true)
		if err != nil {
			return Value{}, err
		}
		n, err := parseInteger(line)
		if err != nil {
			return Value{}, err
		}
		if n == -1 {
			return Value{Type: TypeArray, Null: true}, nil
		}
		if n < 0 || n > MaxArrayLen {
			return Value{}, protoError("array length %d out of range", n)
		}
		vals := make([]Value, n)
		for i := range vals {
			v, err := decodeValue(r, depth+1)
			if err != nil {
				return Value{}, err
			}
			vals[i] = v
		}
		return Array(vals...), nil
	default:
		return Value{}, protoError("unexpected type byte %q", prefix)
	}
}

// DecodeCommand 读取一条客户端命令，同时支持：
//   - RESP 数组（元素必须是 bulk string），这是 redis-cli/客户端走的标准路径；
//   - inline 命令（按空白切分），方便 nc/telnet 手工调试。
//
// inline 模式不支持引号转义；遇到空行会跳过，与 Redis 行为一致。
func DecodeCommand(r *bufio.Reader) (Command, error) {
	for {
		first, err := r.Peek(1)
		if err != nil {
			return nil, err
		}
		switch first[0] {
		case byte(TypeArray):
			v, err := DecodeValue(r)
			if err != nil {
				return nil, err
			}
			if v.Null {
				return nil, protoError("null command array")
			}
			if len(v.Array) == 0 {
				return nil, protoError("empty command array")
			}
			cmd := make(Command, len(v.Array))
			for i, el := range v.Array {
				if el.Type != TypeBulkString || el.Null {
					return nil, protoError("command arguments must be bulk strings")
				}
				cmd[i] = []byte(el.Str)
			}
			return cmd, nil
		case byte(TypeSimpleString), byte(TypeError), byte(TypeInteger), byte(TypeBulkString):
			return nil, protoError("expected a command array")
		default:
			line, err := readLine(r, MaxInlineSize, false)
			if err != nil {
				return nil, err
			}
			fields := bytes.Fields(line)
			if len(fields) == 0 {
				continue // 空行按 Redis 行为直接跳过。
			}
			cmd := make(Command, len(fields))
			for i, f := range fields {
				cmd[i] = append([]byte(nil), f...)
			}
			return cmd, nil
		}
	}
}

// EncodeCommand 把 args 编码成 RESP 的 bulk string 数组。
func EncodeCommand(w io.Writer, args ...[]byte) error {
	if len(args) == 0 {
		return errors.New("resp: empty command")
	}
	buf := make([]byte, 0, 32)
	buf = append(buf, byte(TypeArray))
	buf = strconv.AppendInt(buf, int64(len(args)), 10)
	buf = append(buf, crlf...)
	if err := writeAll(w, buf); err != nil {
		return err
	}
	for _, arg := range args {
		buf = buf[:0]
		buf = append(buf, byte(TypeBulkString))
		buf = strconv.AppendInt(buf, int64(len(arg)), 10)
		buf = append(buf, crlf...)
		if err := writeAll(w, buf); err != nil {
			return err
		}
		if err := writeAll(w, arg); err != nil {
			return err
		}
		if err := writeAll(w, crlf); err != nil {
			return err
		}
	}
	return nil
}

// Encode 把 v 写入 w。
func Encode(w io.Writer, v Value) error {
	switch v.Type {
	case TypeSimpleString, TypeError:
		if strings.ContainsAny(v.Str, "\r\n") {
			return errors.New("resp: simple string contains CR or LF")
		}
		if err := writeAll(w, []byte{byte(v.Type)}); err != nil {
			return err
		}
		if err := writeAll(w, []byte(v.Str)); err != nil {
			return err
		}
		return writeAll(w, crlf)
	case TypeInteger:
		buf := make([]byte, 0, 32)
		buf = append(buf, byte(TypeInteger))
		buf = strconv.AppendInt(buf, v.Int, 10)
		buf = append(buf, crlf...)
		return writeAll(w, buf)
	case TypeBulkString:
		if v.Null {
			return writeAll(w, []byte("$-1\r\n"))
		}
		buf := make([]byte, 0, 32)
		buf = append(buf, byte(TypeBulkString))
		buf = strconv.AppendInt(buf, int64(len(v.Str)), 10)
		buf = append(buf, crlf...)
		if err := writeAll(w, buf); err != nil {
			return err
		}
		if err := writeAll(w, []byte(v.Str)); err != nil {
			return err
		}
		return writeAll(w, crlf)
	case TypeArray:
		if v.Null {
			return writeAll(w, []byte("*-1\r\n"))
		}
		buf := make([]byte, 0, 32)
		buf = append(buf, byte(TypeArray))
		buf = strconv.AppendInt(buf, int64(len(v.Array)), 10)
		buf = append(buf, crlf...)
		if err := writeAll(w, buf); err != nil {
			return err
		}
		for _, el := range v.Array {
			if err := Encode(w, el); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("resp: unknown value type %q", byte(v.Type))
	}
}

// readLine 读取一行并去掉行尾。
//
// 坑点：bufio.Reader 的缓冲区可能比一行小，ReadSlice 会返回 ErrBufferFull；
// 这里循环拼接后再判断上限，避免长行被截断或无限分配。
// RESP 标准要求 CRLF，所以 typed value 传 requireCRLF=true；inline 命令来自
// nc/telnet，允许只有 LF，调试更方便。
func readLine(r *bufio.Reader, limit int, requireCRLF bool) ([]byte, error) {
	line := make([]byte, 0, 64)
	for {
		frag, err := r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			line = append(line, frag...)
			if len(line) > limit {
				return nil, protoError("line exceeds %d bytes", limit)
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		line = append(line, frag...)
		break
	}
	if len(line) > limit {
		return nil, protoError("line exceeds %d bytes", limit)
	}
	if len(line) == 0 || line[len(line)-1] != '\n' {
		return nil, protoError("line is not LF terminated")
	}
	line = line[:len(line)-1]
	if requireCRLF {
		if len(line) == 0 || line[len(line)-1] != '\r' {
			return nil, protoError("line is not CRLF terminated")
		}
		line = line[:len(line)-1]
	} else if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	return line, nil
}

// parseInteger 解析 RESP 的十进制整数。ParseInt 允许前导正负号，
// 与 RESP 规范一致；非法字符统一转成 ErrProtocol。
func parseInteger(line []byte) (int64, error) {
	n, err := strconv.ParseInt(string(line), 10, 64)
	if err != nil {
		return 0, protoError("invalid integer %q", line)
	}
	return n, nil
}

// writeAll 处理 Write 的短写：io.Writer 允许一次只写一部分，必须循环到
// 全部写完或出错，否则网络缓冲区满时会丢掉回复尾部。
func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
