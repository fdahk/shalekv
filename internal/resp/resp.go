package resp

import (
	"bufio"
	"errors"
	"io"
)

// ErrNotImplemented is returned by the placeholder codec until M1a lands.
var ErrNotImplemented = errors.New("resp: not implemented (planned M1a)")

// Type is a RESP value type byte.
type Type byte

const (
	TypeSimpleString Type = '+'
	TypeError        Type = '-'
	TypeInteger      Type = ':'
	TypeBulkString   Type = '$'
	TypeArray        Type = '*'
)

// Value is one decoded RESP value. Exactly one of Str, Int or Array is
// meaningful, selected by Type; Null marks a RESP null bulk string.
type Value struct {
	Type  Type
	Str   string
	Int   int64
	Array []Value
	Null  bool
}

// Command is a decoded request: argv[0] is the command name.
type Command []string

// DecodeCommand reads one command from r.
func DecodeCommand(r *bufio.Reader) (Command, error) {
	_ = r
	return nil, ErrNotImplemented
}

// Encode writes v to w.
func Encode(w io.Writer, v Value) error {
	_ = w
	_ = v
	return ErrNotImplemented
}
