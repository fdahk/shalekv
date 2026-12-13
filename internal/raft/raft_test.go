package raft

import (
	"errors"
	"sync"
	"testing"
)

type recordingSM struct {
	mu      sync.Mutex
	applied []string
}

func (s *recordingSM) Apply(entries []LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		if len(e.Data) > 0 {
			s.applied = append(s.applied, string(e.Data))
		}
	}
}

func (s *recordingSM) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.applied))
	copy(out, s.applied)
	return out
}

type raftCluster struct {
	t        *testing.T
	nodes    []*Raft
	storages []*DiskStorage
	sms      []*recordingSM
	dropTo   map[uint64]bool
}

func newRaftCluster(t *testing.T, n int) *raftCluster {
	t.Helper()
	c := &raftCluster{t: t, dropTo: make(map[uint64]bool)}
	peers := make([]uint64, n)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	for i := 1; i <= n; i++ {
		dir := t.TempDir()
		st, err := OpenStorage(dir)
		if err != nil {
			t.Fatal(err)
		}
		sm := &recordingSM{}
		node, err := NewRaft(Config{
			ID:            uint64(i),
			Peers:         peers,
			ElectionTick:  20,
			HeartbeatTick: 2,
		}, st, sm)
		if err != nil {
			t.Fatal(err)
		}
		c.storages = append(c.storages, st)
		c.sms = append(c.sms, sm)
		c.nodes = append(c.nodes, node)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
		for _, st := range c.storages {
			_ = st.Close()
		}
	})
	return c
}

// pump 把出站消息逐轮送入目标节点，直到没有新消息。
func (c *raftCluster) pump() {
	for {
		moved := false
		for _, n := range c.nodes {
			msgs := n.ReadMessages()
			for _, m := range msgs {
				if m.To == 0 || int(m.To) > len(c.nodes) {
					continue
				}
				if c.dropTo[m.To] {
					continue
				}
				if err := c.nodes[m.To-1].Step(m); err != nil {
					c.t.Fatalf("node %d step: %v", m.To, err)
				}
				moved = true
			}
		}
		if !moved {
			return
		}
	}
}

func (c *raftCluster) tick(id uint64, times int) {
	for i := 0; i < times; i++ {
		c.nodes[id-1].Tick()
		c.pump()
	}
}

func (c *raftCluster) leader() *Raft {
	var leader *Raft
	for _, n := range c.nodes {
		if n.State() == Leader {
			if leader != nil {
				c.t.Fatalf("multiple leaders: %d and %d", leader.cfg.ID, n.cfg.ID)
			}
			leader = n
		}
	}
	if leader == nil {
		c.t.Fatal("no leader")
	}
	return leader
}

func (c *raftCluster) waitApplied(index uint64) {
	for i := 0; i < 200; i++ {
		c.pump()
		ok := true
		for _, n := range c.nodes {
			if n.Applied() < index {
				ok = false
				break
			}
		}
		if ok {
			return
		}
	}
	for i, n := range c.nodes {
		c.t.Fatalf("node %d applied=%d commit=%d, want applied>=%d", i+1, n.Applied(), n.Commit(), index)
	}
}

func TestRaftElection(t *testing.T) {
	c := newRaftCluster(t, 3)
	c.tick(1, 40)
	leader := c.leader()
	if leader.cfg.ID != 1 {
		t.Fatalf("leader = %d, want 1", leader.cfg.ID)
	}
	for _, n := range c.nodes {
		if n.Leader() != 1 {
			t.Fatalf("node %d leader = %d, want 1", n.cfg.ID, n.Leader())
		}
	}
}

func TestRaftReplication(t *testing.T) {
	c := newRaftCluster(t, 3)
	c.tick(1, 40)
	leader := c.leader()

	idx, err := leader.Propose([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	c.pump()
	c.waitApplied(idx)
	for i, sm := range c.sms {
		got := sm.snapshot()
		if len(got) != 1 || got[0] != "a" {
			t.Fatalf("node %d applied %v, want [a]", i+1, got)
		}
	}
}

func TestRaftLeaderFailover(t *testing.T) {
	c := newRaftCluster(t, 3)
	c.tick(1, 40)
	leader := c.leader()
	idx, err := leader.Propose([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	c.pump()
	c.waitApplied(idx)

	// 只推进节点 2 的时钟，让它超时并竞选；节点 1 收到更高 term 后退位。
	c.tick(2, 60)
	newLeader := c.leader()
	if newLeader.cfg.ID != 2 {
		t.Fatalf("new leader = %d, want 2", newLeader.cfg.ID)
	}
	idx2, err := newLeader.Propose([]byte("b"))
	if err != nil {
		t.Fatal(err)
	}
	c.pump()
	c.waitApplied(idx2)
	for i, sm := range c.sms {
		got := sm.snapshot()
		if len(got) != 2 || got[0] != "a" || got[1] != "b" {
			t.Fatalf("node %d applied %v, want [a b]", i+1, got)
		}
	}
}

func TestRaftLaggingFollowerCatchesUp(t *testing.T) {
	c := newRaftCluster(t, 3)
	c.tick(1, 40)
	leader := c.leader()

	// 丢掉发往节点 3 的消息；leader 仍可凭自己和节点 2 的多数派提交。
	c.dropTo[3] = true
	idx, err := leader.Propose([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100 && leader.Commit() < idx; i++ {
		c.pump()
	}
	if leader.Commit() < idx {
		t.Fatalf("leader commit = %d, want >= %d", leader.Commit(), idx)
	}

	// 恢复网络并触发心跳，节点 3 必须补上缺口。
	c.dropTo[3] = false
	c.tick(1, 5)
	c.waitApplied(idx)
	if got := c.sms[2].snapshot(); len(got) != 1 || got[0] != "a" {
		t.Fatalf("lagging follower applied %v, want [a]", got)
	}
}

func TestRaftRejectProposalOnFollower(t *testing.T) {
	c := newRaftCluster(t, 3)
	c.tick(1, 40)
	c.leader()
	for _, n := range c.nodes {
		if n.State() != Leader {
			if _, err := n.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
				t.Fatalf("follower Propose = %v, want ErrNotLeader", err)
			}
			return
		}
	}
	t.Fatal("no follower found")
}

func TestRaftSingleNodeRestart(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	sm := &recordingSM{}
	node, err := NewRaft(Config{ID: 1, Peers: []uint64{1}, ElectionTick: 5, HeartbeatTick: 1}, st, sm)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20 && node.State() != Leader; i++ {
		node.Tick()
	}
	if node.State() != Leader {
		t.Fatal("single node did not become leader")
	}
	idx, err := node.Propose([]byte("persist"))
	if err != nil {
		t.Fatal(err)
	}
	node.ReadMessages()
	if node.Commit() < idx {
		t.Fatalf("commit = %d, want >= %d", node.Commit(), idx)
	}
	if got := sm.snapshot(); len(got) != 1 || got[0] != "persist" {
		t.Fatalf("applied = %v", got)
	}
	node.Stop()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// 重开同一份存储，commit 之前的日志必须重放给新状态机。
	st2, err := OpenStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	sm2 := &recordingSM{}
	node2, err := NewRaft(Config{ID: 1, Peers: []uint64{1}, ElectionTick: 5, HeartbeatTick: 1}, st2, sm2)
	if err != nil {
		t.Fatal(err)
	}
	defer node2.Stop()
	got := sm2.snapshot()
	if len(got) != 1 || got[0] != "persist" {
		t.Fatalf("replayed = %v", got)
	}
	if node2.Term() == 0 {
		t.Fatal("term not restored")
	}
}

func TestRaftMessageAfterStop(t *testing.T) {
	c := newRaftCluster(t, 1)
	c.nodes[0].Stop()
	if err := c.nodes[0].Step(Message{Type: MsgVote, From: 2, Term: 1}); !errors.Is(err, ErrStopped) {
		t.Fatalf("Step after Stop = %v, want ErrStopped", err)
	}
}
