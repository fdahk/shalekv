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
	// dropTo 由测试主 goroutine 与 pump goroutine 并发访问，必须加锁；
	// 之前缺锁被 -race 抓到过，见 docs/开发记录/问题与踩坑记录.md F8。
	dropMu sync.Mutex
	dropTo map[uint64]bool
}

func (c *testCluster) setDrop(id uint64, drop bool) {
	c.dropMu.Lock()
	c.dropTo[id] = drop
	c.dropMu.Unlock()
}

func newTestCluster(t *testing.T, n int) *testCluster {
	return newTestClusterWithThreshold(t, n, 0)
}

func newTestClusterWithThreshold(t *testing.T, n int, threshold uint64) *testCluster {
	t.Helper()
	peers := make([]uint64, n)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	c := &testCluster{t: t, stop: make(chan struct{}), dropTo: make(map[uint64]bool)}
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
			ID:                uint64(i),
			Peers:             peers,
			ElectionTick:      20,
			HeartbeatTick:     2,
			SnapshotThreshold: threshold,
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
			c.dropMu.Lock()
			drop := c.dropTo[m.To]
			c.dropMu.Unlock()
			if drop {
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

func TestRaftKVTTLAndCAS(t *testing.T) {
	c := newTestCluster(t, 1)
	c.tick(1, 40)
	c.waitLeader(1)
	kv := c.nodes[0].kv

	if err := kv.PutWithTTL([]byte("t"), []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	ttl, has, err := kv.TTL([]byte("t"))
	if err != nil || !has || ttl <= 0 || ttl > time.Minute {
		t.Fatalf("TTL = %v, %v, %v", ttl, has, err)
	}
	existed, err := kv.Expire([]byte("t"), time.Second)
	if err != nil || !existed {
		t.Fatalf("Expire = %v, %v", existed, err)
	}
	ok, err := kv.CAS([]byte("t"), []byte("v"), []byte("v2"), false)
	if err != nil || !ok {
		t.Fatalf("CAS success = %v, %v", ok, err)
	}
	if got, err := kv.Get([]byte("t")); err != nil || string(got) != "v2" {
		t.Fatalf("Get after CAS = %q, %v", got, err)
	}
	ok, err = kv.CAS([]byte("t"), []byte("wrong"), []byte("v3"), false)
	if err != nil || ok {
		t.Fatalf("CAS mismatch = %v, %v", ok, err)
	}
	ok, err = kv.CAS([]byte("missing"), nil, []byte("x"), true)
	if err != nil || !ok {
		t.Fatalf("CAS missing = %v, %v", ok, err)
	}
}

func TestCommandCodec(t *testing.T) {
	put := encodePut([]byte("k"), []byte("v"))
	cmd, err := decodeCommand(put)
	if err != nil || cmd.op != cmdPut || string(cmd.key) != "k" || string(cmd.value) != "v" {
		t.Fatalf("decode put = %+v, %v", cmd, err)
	}
	del := encodeDelete([]byte("k"))
	cmd, err = decodeCommand(del)
	if err != nil || cmd.op != cmdDelete || string(cmd.key) != "k" || len(cmd.value) != 0 {
		t.Fatalf("decode delete = %+v, %v", cmd, err)
	}
	putTTL := encodePutTTL([]byte("k"), []byte("v"), time.Second)
	cmd, err = decodeCommand(putTTL)
	if err != nil || cmd.op != cmdPutTTL || cmd.ttl != time.Second || string(cmd.value) != "v" {
		t.Fatalf("decode putttl = %+v, %v", cmd, err)
	}
	expire := encodeExpire([]byte("k"), -time.Second)
	cmd, err = decodeCommand(expire)
	if err != nil || cmd.op != cmdExpire || cmd.ttl != -time.Second {
		t.Fatalf("decode expire = %+v, %v", cmd, err)
	}
	cas := encodeCAS([]byte("k"), []byte("old"), []byte("new"), false)
	cmd, err = decodeCommand(cas)
	if err != nil || cmd.op != cmdCAS || string(cmd.expected) != "old" || string(cmd.value) != "new" || cmd.expectMissing {
		t.Fatalf("decode cas = %+v, %v", cmd, err)
	}
	casMissing := encodeCAS([]byte("k"), nil, []byte("new"), true)
	cmd, err = decodeCommand(casMissing)
	if err != nil || !cmd.expectMissing || len(cmd.value) != 3 {
		t.Fatalf("decode cas missing = %+v, %v", cmd, err)
	}
	for _, bad := range [][]byte{
		nil,
		{cmdPut, 0, 0, 0},
		{cmdPut, 0, 0, 0, 1, 'k'},
		{cmdDelete, 0, 0, 0, 1, 'k', 'x'},
		{cmdPutTTL, 0, 0, 0, 1, 'k'},
		{cmdExpire, 0, 0, 0, 1, 'k'},
		{cmdCAS, 0, 0, 0, 1, 'k'},
		{99, 0, 0, 0, 0},
	} {
		if _, err := decodeCommand(bad); !errors.Is(err, ErrBadCommand) {
			t.Fatalf("decode %x = %v, want ErrBadCommand", bad, err)
		}
	}
}

func TestRaftKVSnapshotRestart(t *testing.T) {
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
	if err := kv.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := kv.PutWithTTL([]byte("ttl"), []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := kv.Snapshot(); err != nil {
		t.Fatal(err)
	}
	snapIndex := kv.SnapshotIndex()
	if snapIndex == 0 {
		t.Fatal("snapshot index is zero")
	}
	if first, err := st.FirstIndex(); err != nil || first != snapIndex+1 {
		t.Fatalf("FirstIndex = %d, %v, want %d", first, err, snapIndex+1)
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
	if got, err := engine2.Get([]byte("a")); err != nil || string(got) != "1" {
		t.Fatalf("Get a after snapshot restart = %q, %v", got, err)
	}
	ttl, has, err := kv2.TTL([]byte("ttl"))
	if err != nil || !has || ttl <= 0 {
		t.Fatalf("TTL after snapshot restart = %v, %v, %v", ttl, has, err)
	}
	if kv2.SnapshotIndex() != snapIndex {
		t.Fatalf("SnapshotIndex after restart = %d, want %d", kv2.SnapshotIndex(), snapIndex)
	}
	if kv2.Node().Applied() < snapIndex {
		t.Fatalf("Applied after restart = %d, want >= %d", kv2.Node().Applied(), snapIndex)
	}
	if first, err := st2.FirstIndex(); err != nil || first != snapIndex+1 {
		t.Fatalf("FirstIndex after restart = %d, %v, want %d", first, err, snapIndex+1)
	}
}

func TestRaftKVInstallSnapshot(t *testing.T) {
	c := newTestCluster(t, 3)
	c.tick(1, 40)
	c.waitLeader(1)
	leader := c.nodes[0].kv
	if err := leader.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	c.waitValue("a", "1")

	c.setDrop(3, true)
	if err := leader.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := leader.Put([]byte("c"), []byte("3")); err != nil {
		t.Fatal(err)
	}
	// 节点 2 应已跟上；节点 3 被丢包。
	for i := 0; i < 1000; i++ {
		got, err := c.nodes[1].engine.Get([]byte("c"))
		if err == nil && string(got) == "3" {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := leader.Snapshot(); err != nil {
		t.Fatal(err)
	}
	snapIndex := leader.SnapshotIndex()
	if snapIndex == 0 {
		t.Fatal("snapshot index is zero")
	}

	c.setDrop(3, false)
	c.tick(1, 10)
	c.waitValue("a", "1")
	c.waitValue("b", "2")
	c.waitValue("c", "3")
	if c.nodes[2].kv.Node().Applied() < snapIndex {
		t.Fatalf("node3 applied=%d, want >= snapshot %d", c.nodes[2].kv.Node().Applied(), snapIndex)
	}
	if c.nodes[2].kv.SnapshotIndex() != snapIndex {
		t.Fatalf("node3 snapshot=%d, want %d", c.nodes[2].kv.SnapshotIndex(), snapIndex)
	}
	if first, err := c.nodes[2].st.FirstIndex(); err != nil || first != snapIndex+1 {
		t.Fatalf("node3 first log index=%d, %v, want %d", first, err, snapIndex+1)
	}
}

func TestRaftKVAutomaticSnapshot(t *testing.T) {
	c := newTestClusterWithThreshold(t, 1, 3)
	c.tick(1, 40)
	c.waitLeader(1)
	kv := c.nodes[0].kv
	for i := 0; i < 6; i++ {
		key := []byte{byte('a' + i)}
		value := []byte{byte('0' + i)}
		if err := kv.Put(key, value); err != nil {
			t.Fatal(err)
		}
	}
	snapIndex := kv.SnapshotIndex()
	if snapIndex == 0 {
		t.Fatal("automatic snapshot was not triggered")
	}
	first, err := c.nodes[0].st.FirstIndex()
	if err != nil || first != snapIndex+1 {
		t.Fatalf("FirstIndex = %d, %v, want %d", first, err, snapIndex+1)
	}
	if err := kv.Snapshot(); err != nil {
		t.Fatalf("manual snapshot after auto: %v", err)
	}
}
