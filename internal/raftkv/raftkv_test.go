package raftkv

import (
	"bytes"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"shalekv/internal/raft"
	"shalekv/internal/storage"
)

type testNode struct {
	kv     *KV
	engine *storage.Engine
	st     *raft.DiskStorage
}

type testCluster struct {
	t     *testing.T
	nodes []*testNode
	stop  chan struct{}
	wg    sync.WaitGroup
}

func newTestCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	peers := make([]uint64, n)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	c := &testCluster{t: t, stop: make(chan struct{})}
	for i := 1; i <= n; i++ {
		root := t.TempDir()
		engine, err := storage.Open(storage.Options{
			Dir:            filepath.Join(root, "engine"),
			MemTableSize:   1 << 20,
			BlockCacheSize: 1 << 20,
			SyncMode:       storage.SyncNever,
		})
		if err != nil {
			t.Fatal(err)
		}
		st, err := raft.OpenStorage(filepath.Join(root, "raft"))
		if err != nil {
			t.Fatal(err)
		}
		kv, err := New(engine, raft.Config{
			ID:            uint64(i),
			Peers:         peers,
			ElectionTick:  20,
			HeartbeatTick: 2,
		}, st, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, &testNode{kv: kv, engine: engine, st: st})
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(200 * time.Microsecond)
		defer ticker.Stop()
		for {
			select {
			case <-c.stop:
				return
			case <-ticker.C:
				c.pump()
			}
		}
	}()
	t.Cleanup(func() {
		close(c.stop)
		c.wg.Wait()
		for _, n := range c.nodes {
			_ = n.kv.Close()
			_ = n.engine.Close()
			_ = n.st.Close()
		}
	})
	return c
}

func (c *testCluster) pump() {
	for _, n := range c.nodes {
		for _, m := range n.kv.Node().ReadMessages() {
			if m.To == 0 || int(m.To) > len(c.nodes) {
				continue
			}
			if err := c.nodes[m.To-1].kv.Node().Step(m); err != nil && !errors.Is(err, raft.ErrStopped) {
				c.t.Errorf("node %d step: %v", m.To, err)
			}
		}
	}
}

func (c *testCluster) tick(id uint64, times int) {
	for i := 0; i < times; i++ {
		c.nodes[id-1].kv.Node().Tick()
		time.Sleep(50 * time.Microsecond)
	}
}

func (c *testCluster) waitLeader(id uint64) {
	for i := 0; i < 1000; i++ {
		if c.nodes[id-1].kv.Node().State() == raft.Leader {
			return
		}
		time.Sleep(time.Millisecond)
	}
	c.t.Fatalf("node %d did not become leader", id)
}

func (c *testCluster) waitValue(key, value string) {
	for i := 0; i < 1000; i++ {
		ok := true
		for _, n := range c.nodes {
			got, err := n.engine.Get([]byte(key))
			if err != nil || !bytes.Equal(got, []byte(value)) {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	c.t.Fatalf("value %q/%q did not converge", key, value)
}

func TestRaftKVPutReplicates(t *testing.T) {
	c := newTestCluster(t, 3)
	c.tick(1, 40)
	c.waitLeader(1)

	if err := c.nodes[0].kv.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	c.waitValue("a", "1")

	for i, n := range c.nodes {
		if i == 0 {
			continue
		}
		if err := n.kv.Put([]byte("x"), []byte("y")); !errors.Is(err, raft.ErrNotLeader) {
			t.Fatalf("follower %d Put = %v, want ErrNotLeader", i+1, err)
		}
	}
}

func TestRaftKVFailover(t *testing.T) {
	c := newTestCluster(t, 3)
	c.tick(1, 40)
	c.waitLeader(1)
	if err := c.nodes[0].kv.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	c.waitValue("a", "1")

	// 只推进节点 2，让它在更高 term 当选。
	c.tick(2, 60)
	c.waitLeader(2)
	if err := c.nodes[1].kv.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	c.waitValue("b", "2")
	c.waitValue("a", "1")
}

func TestRaftKVLinearizableRead(t *testing.T) {
	c := newTestCluster(t, 3)
	c.tick(1, 40)
	c.waitLeader(1)
	if err := c.nodes[0].kv.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	c.waitValue("a", "1")

	got, err := c.nodes[0].kv.GetLinearizable([]byte("a"))
	if err != nil || string(got) != "1" {
		t.Fatalf("leader linearizable Get = %q, %v", got, err)
	}
	for i := 1; i < len(c.nodes); i++ {
		if _, err := c.nodes[i].kv.GetLinearizable([]byte("a")); !errors.Is(err, raft.ErrNotLeader) {
			t.Fatalf("follower %d GetLinearizable = %v, want ErrNotLeader", i+1, err)
		}
	}
}

func TestRaftKVRestartReplay(t *testing.T) {
	root := t.TempDir()
	openNode := func() (*KV, *storage.Engine, *raft.DiskStorage) {
		engine, err := storage.Open(storage.Options{
			Dir:            filepath.Join(root, "engine"),
			MemTableSize:   1 << 20,
			BlockCacheSize: 1 << 20,
			SyncMode:       storage.SyncNever,
		})
		if err != nil {
			t.Fatal(err)
		}
		st, err := raft.OpenStorage(filepath.Join(root, "raft"))
		if err != nil {
			t.Fatal(err)
		}
		kv, err := New(engine, raft.Config{
			ID: 1, Peers: []uint64{1}, ElectionTick: 5, HeartbeatTick: 1,
		}, st, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return kv, engine, st
	}

	kv, engine, st := openNode()
	for i := 0; i < 20 && kv.Node().State() != raft.Leader; i++ {
		kv.Node().Tick()
	}
	if kv.Node().State() != raft.Leader {
		t.Fatal("single node not leader")
	}
	if err := kv.Put([]byte("persist"), []byte("yes")); err != nil {
		t.Fatal(err)
	}
	_ = kv.Close()
	_ = engine.Close()
	_ = st.Close()

	kv2, engine2, st2 := openNode()
	defer func() {
		_ = kv2.Close()
		_ = engine2.Close()
		_ = st2.Close()
	}()
	if got, err := engine2.Get([]byte("persist")); err != nil || string(got) != "yes" {
		t.Fatalf("after restart Get = %q, %v", got, err)
	}
	if kv2.Node().Applied() == 0 {
		t.Fatal("committed entries were not replayed to the new state machine")
	}
}

func TestCommandCodec(t *testing.T) {
	put := encodePut([]byte("k"), []byte("v"))
	op, key, value, err := decodeCommand(put)
	if err != nil || op != cmdPut || string(key) != "k" || string(value) != "v" {
		t.Fatalf("decode put = %d %q %q %v", op, key, value, err)
	}
	del := encodeDelete([]byte("k"))
	op, key, value, err = decodeCommand(del)
	if err != nil || op != cmdDelete || string(key) != "k" || len(value) != 0 {
		t.Fatalf("decode delete = %d %q %q %v", op, key, value, err)
	}
	for _, bad := range [][]byte{
		nil,
		{cmdPut, 0, 0, 0},
		{cmdPut, 0, 0, 0, 1, 'k'},
		{cmdDelete, 0, 0, 0, 1, 'k', 'x'},
		{99, 0, 0, 0, 0},
	} {
		if _, _, _, err := decodeCommand(bad); !errors.Is(err, ErrBadCommand) {
			t.Fatalf("decode %x = %v, want ErrBadCommand", bad, err)
		}
	}
}
