package command

import (
	"errors"
	"sync"
	"testing"

	"shalekv/internal/raft"
	"shalekv/internal/storage"
)

type fakeRaftKV struct {
	mu     sync.Mutex
	data   map[string][]byte
	putErr error
}

func newFakeRaftKV() *fakeRaftKV {
	return &fakeRaftKV{data: make(map[string][]byte)}
}

func (f *fakeRaftKV) Get(key []byte) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.data[string(key)]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}

func (f *fakeRaftKV) Put(key, value []byte) error {
	if f.putErr != nil {
		return f.putErr
	}
	f.mu.Lock()
	f.data[string(key)] = append([]byte(nil), value...)
	f.mu.Unlock()
	return nil
}

func (f *fakeRaftKV) Delete(key []byte) error {
	f.mu.Lock()
	delete(f.data, string(key))
	f.mu.Unlock()
	return nil
}

func TestRaftExecutorBasic(t *testing.T) {
	h := NewRaftExecutor(newFakeRaftKV())
	assertSimple(t, run(h, "SET", "k", "v"), "OK")
	assertBulk(t, run(h, "GET", "k"), "v")
	assertInt(t, run(h, "EXISTS", "k", "missing"), 1)
	assertInt(t, run(h, "DEL", "k", "missing"), 1)
	assertNull(t, run(h, "GET", "k"))
	assertInt(t, run(h, "EXISTS", "k"), 0)
	assertSimple(t, run(h, "PING"), "PONG")
	assertBulk(t, run(h, "PING", "x"), "x")
	assertSimple(t, run(h, "QUIT"), "OK")
}

func TestRaftExecutorRejectsTTL(t *testing.T) {
	h := NewRaftExecutor(newFakeRaftKV())
	assertErrorContains(t, run(h, "SET", "k", "v", "EX", "1"), "TTL is not supported")
	assertErrorContains(t, run(h, "TTL", "k"), "not supported in raft mode")
	assertErrorContains(t, run(h, "EXPIRE", "k", "1"), "not supported in raft mode")
	assertErrorContains(t, run(h, "CAS", "k", "-", "v"), "not supported in raft mode")
}

func TestRaftExecutorNotLeader(t *testing.T) {
	kv := newFakeRaftKV()
	kv.putErr = raft.ErrNotLeader
	h := NewRaftExecutor(kv)
	assertErrorContains(t, run(h, "SET", "k", "v"), "not leader")
}

func TestRaftExecutorErrors(t *testing.T) {
	h := NewRaftExecutor(newFakeRaftKV())
	assertErrorContains(t, run(h, "SET", "k"), "wrong number")
	assertErrorContains(t, run(h, "SET"), "wrong number")
	assertErrorContains(t, run(h, "GET"), "wrong number")
	assertErrorContains(t, run(h, "DEL"), "wrong number")
	assertErrorContains(t, run(h, "NOPE"), "unknown command")
}

func TestRaftExecutorFakeDeleteNotFound(t *testing.T) {
	kv := newFakeRaftKV()
	h := NewRaftExecutor(kv)
	assertInt(t, run(h, "DEL", "missing"), 0)
	kv.data["x"] = []byte("1")
	assertInt(t, run(h, "DEL", "x"), 1)
	if err := kv.Delete([]byte("x")); err != nil && !errors.Is(err, storage.ErrNotFound) {
		t.Fatal(err)
	}
}
