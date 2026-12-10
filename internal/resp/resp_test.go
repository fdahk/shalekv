package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func reader(s string) *bufio.Reader {
	return bufio.NewReader(strings.NewReader(s))
}

func TestEncodeValue(t *testing.T) {
	tests := []struct {
		name string
		v    Value
		want string
	}{
		{"simple", Simple("OK"), "+OK\r\n"},
		{"error", Err("ERR bad"), "-ERR bad\r\n"},
		{"integer", Int(-42), ":-42\r\n"},
		{"bulk", Bulk([]byte("hello")), "$5\r\nhello\r\n"},
		{"empty bulk", Bulk(nil), "$0\r\n\r\n"},
		{"null bulk", NullBulk(), "$-1\r\n"},
		{"empty array", Array(), "*0\r\n"},
		{"null array", Value{Type: TypeArray, Null: true}, "*-1\r\n"},
		{
			"nested array",
			Array(Simple("a"), Int(1), Bulk([]byte("x\r\n"))),
			"*3\r\n+a\r\n:1\r\n$3\r\nx\r\n\r\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := Encode(&buf, tt.v); err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if got := buf.String(); got != tt.want {
				t.Fatalf("Encode = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestEncodeSimpleStringRejectsCRLF(t *testing.T) {
	var buf bytes.Buffer
	if err := Encode(&buf, Simple("a\r\nb")); err == nil {
		t.Fatal("expected error for CR/LF in simple string")
	}
}

func TestDecodeValueRoundTrip(t *testing.T) {
	values := []Value{
		Simple("OK"),
		Err("ERR nope"),
		Int(1 << 40),
		Bulk([]byte("binary\x00value\r\n")),
		NullBulk(),
		Array(),
		{Type: TypeArray, Null: true},
		Array(Simple("a"), Array(Int(1), Bulk(nil)), Bulk([]byte("tail"))),
	}
	for _, v := range values {
		var buf bytes.Buffer
		if err := Encode(&buf, v); err != nil {
			t.Fatalf("Encode(%v): %v", v, err)
		}
		got, err := DecodeValue(reader(buf.String()))
		if err != nil {
			t.Fatalf("DecodeValue(%q): %v", buf.String(), err)
		}
		if !reflect.DeepEqual(got, v) {
			t.Fatalf("round trip = %#v, want %#v", got, v)
		}
	}
}

func TestDecodeCommandArray(t *testing.T) {
	cmd, err := DecodeCommand(reader("*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := Command{[]byte("SET"), []byte("foo"), []byte("bar")}
	if !reflect.DeepEqual(cmd, want) {
		t.Fatalf("command = %q, want %q", cmd, want)
	}
}

func TestDecodeCommandBinary(t *testing.T) {
	key := []byte("k\x00\r\n")
	value := []byte("v\r\n\x00tail")
	var buf bytes.Buffer
	if err := EncodeCommand(&buf, []byte("SET"), key, value); err != nil {
		t.Fatal(err)
	}
	cmd, err := DecodeCommand(reader(buf.String()))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(cmd[1], key) || !bytes.Equal(cmd[2], value) {
		t.Fatalf("binary round trip = %q", cmd)
	}
}

func TestDecodeCommandInline(t *testing.T) {
	r := reader("\r\nPING\r\nSET key value\r\n")
	cmd, err := DecodeCommand(r)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(cmd[0]); got != "PING" {
		t.Fatalf("first command = %q", got)
	}
	cmd, err = DecodeCommand(r)
	if err != nil {
		t.Fatal(err)
	}
	if len(cmd) != 3 || string(cmd[0]) != "SET" || string(cmd[2]) != "value" {
		t.Fatalf("second command = %q", cmd)
	}
}

func TestDecodePipelinedCommands(t *testing.T) {
	r := reader("*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n")
	first, err := DecodeCommand(r)
	if err != nil {
		t.Fatal(err)
	}
	second, err := DecodeCommand(r)
	if err != nil {
		t.Fatal(err)
	}
	if string(first[0]) != "PING" || string(second[0]) != "GET" || string(second[1]) != "k" {
		t.Fatalf("pipelined = %q / %q", first, second)
	}
	if _, err := DecodeCommand(r); !errors.Is(err, io.EOF) {
		t.Fatalf("final err = %v, want EOF", err)
	}
}

func TestDecodeCommandErrors(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty array", "*0\r\n"},
		{"null array", "*-1\r\n"},
		{"simple string element", "*2\r\n$3\r\nGET\r\n+PING\r\n"},
		{"top-level bulk", "$3\r\nfoo\r\n"},
		{"bad array length", "*x\r\n"},
		{"bulk too large", "$999999999999\r\n"},
		{"bulk missing terminator", "$3\r\nfooXX\r\n"},
		{"truncated bulk", "$3\r\nfo"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := DecodeCommand(reader(tt.input))
			if err == nil {
				t.Fatal("expected error")
			}
			if !errors.Is(err, ErrProtocol) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("unexpected error kind: %v", err)
			}
		})
	}
}

func TestDecodeValueRejectsNestedArraysDepth(t *testing.T) {
	var b strings.Builder
	for i := 0; i < maxDepth+2; i++ {
		b.WriteString("*1\r\n")
	}
	b.WriteString("$1\r\nx\r\n")
	if _, err := DecodeValue(reader(b.String())); !errors.Is(err, ErrProtocol) {
		t.Fatalf("err = %v, want protocol error", err)
	}
}
