package command

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"shalekv/internal/raft"
	"shalekv/internal/storage"
)

type fakeRaftKV struct {
	mu     sync.Mutex
	data   map[string][]byte
	ttls   map[string]time.Duration
	putErr error
}

func newFakeRaftKV() *fakeRaftKV {
	return &fakeRaftKV{data: make(map[string][]byte), ttls: make(map[string]time.Duration)}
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
	delete(f.ttls, string(key))
	f.mu.Unlock()
	return nil
}

func (f *fakeRaftKV) Delete(key []byte) error {
	f.mu.Lock()
	delete(f.data, string(key))
	delete(f.ttls, string(key))
	f.mu.Unlock()
	return nil
}

func (f *fakeRaftKV) PutWithTTL(key, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return f.Delete(key)
	}
	f.mu.Lock()
	f.data[string(key)] = append([]byte(nil), value...)
	f.ttls[string(key)] = ttl
	f.mu.Unlock()
	return nil
}

func (f *fakeRaftKV) Expire(key []byte, ttl time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := string(key)
	if _, ok := f.data[k]; !ok {
		return false, nil
	}
	if ttl <= 0 {
		delete(f.data, k)
		delete(f.ttls, k)
	} else {
		f.ttls[k] = ttl
	}
	return true, nil
}

func (f *fakeRaftKV) TTL(key []byte) (time.Duration, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := string(key)
	if _, ok := f.data[k]; !ok {
		return 0, false, storage.ErrNotFound
	}
	ttl, ok := f.ttls[k]
	return ttl, ok, nil
}

func (f *fakeRaftKV) CAS(key, expected, value []byte, expectMissing bool) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := string(key)
	cur, exists := f.data[k]
	if expectMissing {
		if exists {
			return false, nil
		}
	} else if !exists || !bytes.Equal(cur, expected) {
		return false, nil
	}
	f.data[k] = append([]byte(nil), value...)
	delete(f.ttls, k)
	return true, nil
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

func TestRaftExecutorTTLAndCAS(t *testing.T) {
	kv := newFakeRaftKV()
	h := NewRaftExecutor(kv)
	assertSimple(t, run(h, "SET", "k", "v", "EX", "10"), "OK")
	assertInt(t, run(h, "TTL", "k"), 10)
	assertInt(t, run(h, "EXPIRE", "k", "3"), 1)
	assertInt(t, run(h, "TTL", "k"), 3)

	assertInt(t, run(h, "CAS", "k", "v", "v2"), 1)
	assertBulk(t, run(h, "GET", "k"), "v2")
	assertInt(t, run(h, "CAS", "k", "wrong", "v3"), 0)
	assertInt(t, run(h, "CAS", "new", "-", "x"), 1)
	assertInt(t, run(h, "CAS", "new", "-", "y"), 0)
	assertInt(t, run(h, "TTL", "missing"), -2)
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
	assertErrorContains(t, run(h, "SET", "k", "v", "BAD", "1"), "syntax")
}

func TestRaftExecutorDeleteMissing(t *testing.T) {
	kv := newFakeRaftKV()
	h := NewRaftExecutor(kv)
	assertInt(t, run(h, "DEL", "missing"), 0)
	kv.data["x"] = []byte("1")
	assertInt(t, run(h, "DEL", "x"), 1)
}
