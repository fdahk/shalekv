package command

import (
	"strings"
	"testing"
	"time"

	"shalekv/internal/resp"
	"shalekv/internal/storage"
)

func newTestExecutor(t *testing.T) *Executor {
	t.Helper()
	db, err := storage.Open(storage.Options{
		Dir:            t.TempDir(),
		MemTableSize:   1 << 20,
		SyncMode:       storage.SyncNever,
		BlockCacheSize: 1 << 20,
	})
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	})
	return NewExecutor(db)
}

func run(h Handler, args ...string) resp.Value {
	req := Request{Name: args[0]}
	for _, arg := range args[1:] {
		req.Args = append(req.Args, []byte(arg))
	}
	return h.Execute(req)
}

func assertSimple(t *testing.T, v resp.Value, want string) {
	t.Helper()
	if v.Type != resp.TypeSimpleString || v.Str != want {
		t.Fatalf("reply = %#v, want simple %q", v, want)
	}
}

func assertBulk(t *testing.T, v resp.Value, want string) {
	t.Helper()
	if v.Type != resp.TypeBulkString || v.Null || v.Str != want {
		t.Fatalf("reply = %#v, want bulk %q", v, want)
	}
}

func assertNull(t *testing.T, v resp.Value) {
	t.Helper()
	if v.Type != resp.TypeBulkString || !v.Null {
		t.Fatalf("reply = %#v, want null bulk", v)
	}
}

func assertInt(t *testing.T, v resp.Value, want int64) {
	t.Helper()
	if v.Type != resp.TypeInteger || v.Int != want {
		t.Fatalf("reply = %#v, want integer %d", v, want)
	}
}

func assertErrorContains(t *testing.T, v resp.Value, want string) {
	t.Helper()
	if v.Type != resp.TypeError || !strings.Contains(v.Str, want) {
		t.Fatalf("reply = %#v, want error containing %q", v, want)
	}
}

func TestPing(t *testing.T) {
	h := newTestExecutor(t)
	assertSimple(t, run(h, "PING"), "PONG")
	assertBulk(t, run(h, "PING", "hello"), "hello")
	assertErrorContains(t, run(h, "PING", "a", "b"), "wrong number of arguments")
}

func TestSetGetDelExists(t *testing.T) {
	h := newTestExecutor(t)
	assertSimple(t, run(h, "SET", "k", "v1"), "OK")
	assertBulk(t, run(h, "GET", "k"), "v1")
	assertSimple(t, run(h, "SET", "k", "v2"), "OK")
	assertBulk(t, run(h, "GET", "k"), "v2")
	assertNull(t, run(h, "GET", "missing"))

	assertSimple(t, run(h, "SET", "a", "1"), "OK")
	assertSimple(t, run(h, "SET", "b", "2"), "OK")
	assertInt(t, run(h, "EXISTS", "a", "b", "missing", "a"), 3)
	assertInt(t, run(h, "DEL", "a", "missing"), 1)
	assertInt(t, run(h, "EXISTS", "a", "b"), 1)
	assertNull(t, run(h, "GET", "a"))
}

func TestSetWithTTL(t *testing.T) {
	h := newTestExecutor(t)
	assertSimple(t, run(h, "SET", "ex", "v", "EX", "100"), "OK")
	assertInt(t, run(h, "TTL", "ex"), 100)

	assertSimple(t, run(h, "SET", "px", "v", "PX", "50"), "OK")
	assertInt(t, run(h, "TTL", "px"), 1)
	time.Sleep(80 * time.Millisecond)
	assertNull(t, run(h, "GET", "px"))
	assertInt(t, run(h, "TTL", "px"), -2)

	assertErrorContains(t, run(h, "SET", "k", "v", "EX", "0"), "invalid expire")
	assertErrorContains(t, run(h, "SET", "k", "v", "EX", "abc"), "invalid expire")
	assertErrorContains(t, run(h, "SET", "k", "v", "NX"), "syntax error")
	assertErrorContains(t, run(h, "SET", "k", "v", "EX", "1", "extra"), "syntax error")
}

func TestExpireAndTTL(t *testing.T) {
	h := newTestExecutor(t)
	assertSimple(t, run(h, "SET", "k", "v"), "OK")
	assertInt(t, run(h, "TTL", "k"), -1)
	assertInt(t, run(h, "EXPIRE", "k", "100"), 1)
	ttl := run(h, "TTL", "k")
	if ttl.Type != resp.TypeInteger || ttl.Int <= 0 || ttl.Int > 100 {
		t.Fatalf("TTL = %#v, want 1..100", ttl)
	}
	assertBulk(t, run(h, "GET", "k"), "v")
	assertInt(t, run(h, "EXPIRE", "missing", "10"), 0)
	assertInt(t, run(h, "EXPIRE", "k", "0"), 1)
	assertInt(t, run(h, "TTL", "k"), -2)
	assertNull(t, run(h, "GET", "k"))
	assertErrorContains(t, run(h, "EXPIRE", "k", "abc"), "not an integer")
}

func TestCAS(t *testing.T) {
	h := newTestExecutor(t)
	assertInt(t, run(h, "CAS", "k", "-", "v1"), 1)
	assertBulk(t, run(h, "GET", "k"), "v1")
	assertInt(t, run(h, "CAS", "k", "wrong", "v2"), 0)
	assertBulk(t, run(h, "GET", "k"), "v1")
	assertInt(t, run(h, "CAS", "k", "v1", "v2"), 1)
	assertBulk(t, run(h, "GET", "k"), "v2")
	assertInt(t, run(h, "CAS", "k", "v2", ""), 1)
	assertBulk(t, run(h, "GET", "k"), "")
}

func TestErrors(t *testing.T) {
	h := newTestExecutor(t)
	assertErrorContains(t, run(h, "NOPE"), "unknown command")
	assertErrorContains(t, run(h, "GET"), "wrong number of arguments")
	assertErrorContains(t, run(h, "GET", "a", "b"), "wrong number of arguments")
	assertErrorContains(t, run(h, "DEL"), "wrong number of arguments")
	assertErrorContains(t, run(h, "EXISTS"), "wrong number of arguments")
	assertErrorContains(t, run(h, "SET", "k"), "wrong number of arguments")
	assertErrorContains(t, run(h, "SET", "", "v"), "key must not be empty")
	assertErrorContains(t, run(h, "CAS", "k", "-"), "wrong number of arguments")
}

func TestBinaryKeysAndValues(t *testing.T) {
	h := newTestExecutor(t)
	key := []byte{0, 'k', '\r', '\n'}
	value := []byte{'v', 0, '\r', '\n', 'x'}
	req := Request{Name: "SET", Args: [][]byte{key, value}}
	assertSimple(t, h.Execute(req), "OK")

	req = Request{Name: "GET", Args: [][]byte{key}}
	got := h.Execute(req)
	if got.Type != resp.TypeBulkString || got.Str != string(value) {
		t.Fatalf("binary GET = %#v", got)
	}
}
