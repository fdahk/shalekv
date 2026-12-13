package raftkv

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"shalekv/internal/raft"
	"shalekv/internal/storage"
)

// TestRaftKVOverTCP 用真实 TCP transport 跑三节点 Raft + KV。
func TestRaftKVOverTCP(t *testing.T) {
	const n = 3
	peers := []uint64{1, 2, 3}

	transports := make([]*raft.TCPTransport, n)
	addrs := make(map[uint64]string, n)
	for i := 0; i < n; i++ {
		id := uint64(i + 1)
		tr, err := raft.NewTCPTransport(id, "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		transports[i] = tr
		addrs[id] = tr.Addr()
	}
	for _, tr := range transports {
		tr.SetPeers(addrs)
	}

	type node struct {
		kv     *KV
		engine *storage.Engine
		st     *raft.DiskStorage
		driver *raft.Driver
	}
	nodes := make([]*node, 0, n)
	t.Cleanup(func() {
		for _, nd := range nodes {
			if nd.driver != nil {
				nd.driver.Stop()
			}
		}
		for _, tr := range transports {
			if tr != nil {
				_ = tr.Close()
			}
		}
		for _, nd := range nodes {
			_ = nd.kv.Close()
			_ = nd.engine.Close()
			_ = nd.st.Close()
		}
	})

	for i := 0; i < n; i++ {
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
			ID:            uint64(i + 1),
			Peers:         peers,
			ElectionTick:  20,
			HeartbeatTick: 2,
		}, st, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		driver := raft.NewDriver(kv.Node(), transports[i], 2*time.Millisecond)
		driver.Start()
		nodes = append(nodes, &node{kv: kv, engine: engine, st: st, driver: driver})
	}

	var leader *KV
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, nd := range nodes {
			if nd.kv.Node().State() == raft.Leader {
				leader = nd.kv
				break
			}
		}
		if leader != nil {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if leader == nil {
		for i, nd := range nodes {
			t.Logf("node %d state=%v leader=%d driver_err=%v", i+1, nd.kv.Node().State(), nd.kv.Node().Leader(), nd.driver.Err())
		}
		t.Fatal("no leader elected over TCP")
	}

	if err := leader.Put([]byte("tcp"), []byte("ok")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		ok := true
		for _, nd := range nodes {
			got, err := nd.engine.Get([]byte("tcp"))
			if err != nil || !bytes.Equal(got, []byte("ok")) {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	for i, nd := range nodes {
		got, err := nd.engine.Get([]byte("tcp"))
		t.Logf("node %d applied=%d commit=%d value=%q err=%v driver_err=%v",
			i+1, nd.kv.Node().Applied(), nd.kv.Node().Commit(), got, err, nd.driver.Err())
	}
	t.Fatal("TCP replication did not converge")
}
