package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

var (
	// ErrNotLeader 表示当前节点不是 leader，不能处理客户端写。
	ErrNotLeader = errors.New("raft: not leader")
	// ErrStopped 表示节点已经停止。
	ErrStopped = errors.New("raft: stopped")
	// ErrTimeout 表示等待 apply 超时。
	ErrTimeout = errors.New("raft: timeout")
	// ErrNoSnapshotter 表示状态机不支持 Snapshot/Restore。
	ErrNoSnapshotter = errors.New("raft: state machine does not implement Snapshotter")
	// ErrConfChangePending 表示已有成员变更未完成。
	ErrConfChangePending = errors.New("raft: membership change already in progress")
	// ErrPeerExists 表示节点已经在集群中。
	ErrPeerExists = errors.New("raft: peer already exists")
	// ErrPeerNotFound 表示节点不在集群中。
	ErrPeerNotFound = errors.New("raft: peer not found")
	// ErrRemoveSelf 表示暂不支持移除 leader 自身。
	ErrRemoveSelf = errors.New("raft: removing leader itself is not supported")
	// ErrLastPeer 表示不能移除最后一个节点。
	ErrLastPeer = errors.New("raft: cannot remove the last peer")
)

// Snapshotter 是可选能力：状态机可以导出/恢复一份快照。
// 快照必须包含状态机在某个 applied index 上的完整状态。
type Snapshotter interface {
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}

// StateMachine 是 Raft 之下的确定性状态机。
//
// 契约：Apply 必须按日志顺序执行；不能调用回 Raft 的 Step/Propose，
// 否则会和 Raft 的锁形成环。
type StateMachine interface {
	Apply(entries []LogEntry)
}

// Raft 是单个 Raft 组的核心状态机。
//
// 设计边界：
//   - 已实现选举、日志复制、commit/apply、快照/日志压缩、InstallSnapshot；
//   - 已实现单步成员增删（无 joint consensus，一次一个，禁止移除自身）；
//   - ReadIndex/Lease Read 后置；
//   - 消息通过 ReadMessages 取出，由驱动方负责网络发送；测试用内存网络泵；
//   - 持久化通过 Storage，Append/SaveHardState/SaveSnapshot 返回即已 fsync。
//
// 并发：所有公开方法内部加锁；StateMachine.Apply 在锁内执行，必须很快且不可重入。
type Raft struct {
	mu        sync.Mutex
	cfg       Config
	storage   Storage
	sm        StateMachine
	peers     []uint64
	changing  bool
	state     State
	term      uint64
	votedFor  uint64
	commit    uint64
	applied   uint64
	snapIndex uint64
	snapTerm  uint64
	leader    uint64
	heartbeat int
	election  int
	timeout   int
	votes     map[uint64]bool
	progress  map[uint64]*Progress
	outbox    []Message
	stopped   bool
	err       error

	// applyCh 在 applied 推进时关闭并替换，用于向 WaitApplied 广播。
	// 用“关闭 channel”而不是 Cond，是为了让等待方可以带超时 select。
	applyCh chan struct{}
}

var _ StateMachine = (*noopStateMachine)(nil)

type noopStateMachine struct{}

func (noopStateMachine) Apply([]LogEntry) {}

// NewRaft 从 storage 恢复 HardState 与日志，创建 follower 节点。
// commit 之前的日志会在启动时重放给状态机；状态机需要保证重放幂等。
func NewRaft(cfg Config, storage Storage, sm StateMachine) (*Raft, error) {
	if storage == nil {
		return nil, errors.New("raft: nil storage")
	}
	if cfg.ID == 0 {
		return nil, errors.New("raft: node ID must be non-zero")
	}
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick <= 0 || cfg.HeartbeatTick > cfg.ElectionTick {
		cfg.HeartbeatTick = 1
	}
	cfg.Peers = normalizePeers(cfg.ID, cfg.Peers)
	peers, err := storage.LoadConfig()
	if err != nil {
		return nil, err
	}
	if len(peers) == 0 {
		peers = cfg.Peers
	}
	peers = normalizePeers(cfg.ID, peers)
	cfg.Peers = peers
	if sm == nil {
		sm = noopStateMachine{}
	}

	hs, err := storage.LoadHardState()
	if err != nil {
		return nil, err
	}
	snap, err := storage.LoadSnapshot()
	if err != nil {
		return nil, err
	}
	commit := hs.Commit
	if commit < snap.Index {
		// 快照已经包含 index 之前的状态，commit 不能落后于它。
		commit = snap.Index
	}
	r := &Raft{
		cfg:       cfg,
		storage:   storage,
		sm:        sm,
		peers:     peers,
		state:     Follower,
		term:      hs.Term,
		votedFor:  hs.VotedFor,
		commit:    commit,
		applied:   snap.Index,
		snapIndex: snap.Index,
		snapTerm:  snap.Term,
		applyCh:   make(chan struct{}),
	}
	if snap.Index > 0 {
		restorer, ok := sm.(Snapshotter)
		if !ok {
			return nil, fmt.Errorf("%w: snapshot index %d", ErrNoSnapshotter, snap.Index)
		}
		if err := restorer.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("raft: restore snapshot: %w", err)
		}
	}
	r.resetElection()
	if r.commit > r.applied {
		r.applyCommitted()
	}
	return r, nil
}

func normalizePeers(id uint64, peers []uint64) []uint64 {
	seen := make(map[uint64]bool, len(peers)+1)
	out := make([]uint64, 0, len(peers)+1)
	for _, p := range peers {
		if p != 0 && !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	if !seen[id] {
		out = append(out, id)
	}
	return out
}

func (r *Raft) quorum() int { return len(r.peers)/2 + 1 }

func (r *Raft) hasPeerLocked(id uint64) bool {
	for _, p := range r.peers {
		if p == id {
			return true
		}
	}
	return false
}

// Peers 返回当前成员列表的副本。
func (r *Raft) Peers() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]uint64, len(r.peers))
	copy(out, r.peers)
	return out
}

// State 返回当前角色。
func (r *Raft) State() State {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state
}

// Leader 返回当前已知 leader；0 表示未知。
func (r *Raft) Leader() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leader
}

// Term 返回当前任期。
func (r *Raft) Term() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.term
}

// Commit 返回当前提交索引。
func (r *Raft) Commit() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.commit
}

// Applied 返回已应用到状态机的索引。
func (r *Raft) Applied() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applied
}

// ReadMessages 取出并清空待发送消息。驱动方负责真正发送。
func (r *Raft) ReadMessages() []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.outbox
	r.outbox = nil
	return out
}

// Tick 推进逻辑时钟。Follower/Candidate 触发选举，Leader 触发心跳。
func (r *Raft) Tick() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.err != nil {
		return
	}
	if r.state == Leader {
		r.heartbeat++
		if r.heartbeat >= r.cfg.HeartbeatTick {
			r.heartbeat = 0
			for _, p := range r.peers {
				if p != r.cfg.ID {
					r.sendAppend(p)
				}
			}
		}
		return
	}
	r.election++
	if r.election >= r.timeout {
		r.startElection()
	}
}

// Step 处理一条 Raft 消息。
func (r *Raft) Step(msg Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return ErrStopped
	}
	if r.err != nil {
		return r.err
	}
	if msg.Term > r.term {
		r.becomeFollower(msg.Term, 0)
	}
	switch msg.Type {
	case MsgVote:
		r.handleVote(msg)
	case MsgVoteResp:
		r.handleVoteResp(msg)
	case MsgAppend, MsgHeartbeat:
		r.handleAppend(msg)
	case MsgAppendResp:
		r.handleAppendResp(msg)
	case MsgSnapshot:
		r.handleSnapshot(msg)
	case MsgSnapshotResp:
		r.handleAppendResp(msg)
	}
	return r.err
}

// Propose 在 leader 上追加一条普通日志，返回日志索引。
// 返回成功只代表已持久化并开始复制，不代表已提交/应用。
func (r *Raft) Propose(data []byte) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return 0, ErrStopped
	}
	if r.err != nil {
		return 0, r.err
	}
	if r.state != Leader {
		return 0, ErrNotLeader
	}
	return r.appendEntry(EntryNormal, data)
}

type confChange struct {
	ID  uint64 `json:"id"`
	Add bool   `json:"add"`
}

// ChangeMembership 发起一次单节点增删。
//
// 重要限制：这是教学用的单步成员变更，没有 joint consensus；同一时刻只允许
// 一个变更，且不支持移除 leader 自身。生产级实现应使用联合共识/learner。
func (r *Raft) ChangeMembership(id uint64, add bool, timeout time.Duration) error {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return ErrStopped
	}
	if r.err != nil {
		err := r.err
		r.mu.Unlock()
		return err
	}
	if r.state != Leader {
		r.mu.Unlock()
		return ErrNotLeader
	}
	if id == 0 {
		r.mu.Unlock()
		return errors.New("raft: peer ID must be non-zero")
	}
	if r.changing {
		r.mu.Unlock()
		return ErrConfChangePending
	}
	if add {
		if r.hasPeerLocked(id) {
			r.mu.Unlock()
			return ErrPeerExists
		}
	} else {
		if id == r.cfg.ID {
			r.mu.Unlock()
			return ErrRemoveSelf
		}
		if !r.hasPeerLocked(id) {
			r.mu.Unlock()
			return ErrPeerNotFound
		}
		if len(r.peers) <= 1 {
			r.mu.Unlock()
			return ErrLastPeer
		}
	}
	data, err := json.Marshal(confChange{ID: id, Add: add})
	if err != nil {
		r.mu.Unlock()
		return err
	}
	r.changing = true
	idx, err := r.appendEntry(EntryConfChange, data)
	if err != nil {
		r.changing = false
		r.mu.Unlock()
		return err
	}
	r.mu.Unlock()
	return r.WaitApplied(idx, timeout)
}

// Stop 标记节点停止；Storage 由调用方关闭。
func (r *Raft) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = true
}

func (r *Raft) startElection() {
	if !r.hasPeerLocked(r.cfg.ID) {
		return
	}
	r.state = Candidate
	r.term++
	r.votedFor = r.cfg.ID
	r.leader = 0
	r.votes = map[uint64]bool{r.cfg.ID: true}
	r.resetElection()
	if err := r.persist(); err != nil {
		r.err = err
		return
	}
	last, lastTerm := r.lastLog()
	for _, p := range r.peers {
		if p != r.cfg.ID {
			r.send(Message{Type: MsgVote, To: p, Term: r.term, LogIndex: last, LogTerm: lastTerm})
		}
	}
	if r.quorum() == 1 {
		r.becomeLeader()
	}
}

func (r *Raft) becomeLeader() {
	r.state = Leader
	r.leader = r.cfg.ID
	r.heartbeat = 0
	r.changing = false
	last, err := r.storage.LastIndex()
	if err != nil {
		r.err = err
		return
	}
	r.progress = make(map[uint64]*Progress, len(r.peers))
	for _, p := range r.peers {
		if p == r.cfg.ID {
			r.progress[p] = &Progress{Match: last, Next: last + 1, State: Replicate}
		} else {
			r.progress[p] = &Progress{Next: last + 1, State: Probe}
		}
	}
	// 新 leader 追加 noop，用来间接提交之前 term 的日志。
	if _, err := r.appendEntry(EntryNoop, nil); err != nil {
		return
	}
}

func (r *Raft) becomeFollower(term, leader uint64) {
	if term > r.term {
		r.term = term
		r.votedFor = 0
		if err := r.persist(); err != nil {
			r.err = err
		}
	}
	r.state = Follower
	r.leader = leader
	r.votes = nil
	r.progress = nil
	r.changing = false
	r.resetElection()
}

func (r *Raft) resetElection() {
	r.election = 0
	jitter := 0
	if r.cfg.ElectionTick > 1 {
		jitter = int(r.cfg.ID*17) % (r.cfg.ElectionTick/2 + 1)
	}
	r.timeout = r.cfg.ElectionTick + jitter
}

func (r *Raft) persist() error {
	return r.storage.SaveHardState(HardState{Term: r.term, VotedFor: r.votedFor, Commit: r.commit})
}

func (r *Raft) lastLog() (uint64, uint64) {
	last, err := r.storage.LastIndex()
	if err != nil {
		r.err = err
		return 0, 0
	}
	if last == 0 {
		return 0, 0
	}
	term, err := r.storage.Term(last)
	if err != nil {
		r.err = err
		return 0, 0
	}
	return last, term
}

func (r *Raft) appendEntry(typ EntryType, data []byte) (uint64, error) {
	last, err := r.storage.LastIndex()
	if err != nil {
		return 0, err
	}
	e := LogEntry{Index: last + 1, Term: r.term, Type: typ, Data: data}
	if err := r.storage.Append([]LogEntry{e}); err != nil {
		r.err = err
		return 0, err
	}
	if p := r.progress[r.cfg.ID]; p != nil {
		p.Match = e.Index
		p.Next = e.Index + 1
	}
	for _, p := range r.peers {
		if p != r.cfg.ID {
			r.sendAppend(p)
		}
	}
	// 单节点集群没有 follower 响应，自己就是 quorum；这里推进一次。
	r.advanceCommit()
	return e.Index, r.err
}

func (r *Raft) sendAppend(peer uint64) {
	p := r.progress[peer]
	if p == nil {
		return
	}
	last, err := r.storage.LastIndex()
	if err != nil {
		r.err = err
		return
	}
	if p.Next == 0 {
		p.Next = 1
	}
	if p.Next > last+1 {
		p.Next = last + 1
	}
	// follower 需要的下一条已经被快照压缩：直接发 InstallSnapshot。
	if p.Next <= r.snapIndex {
		snap, err := r.storage.LoadSnapshot()
		if err != nil {
			r.err = err
			return
		}
		if snap.Index == 0 {
			r.err = fmt.Errorf("%w: next=%d snapshot index=%d", ErrCompacted, p.Next, r.snapIndex)
			return
		}
		r.send(Message{
			Type: MsgSnapshot, To: peer, Term: r.term,
			LogIndex: snap.Index, LogTerm: snap.Term,
			Snapshot: &snap,
		})
		return
	}
	prev := p.Next - 1
	prevTerm, err := r.storage.Term(prev)
	if err != nil {
		// 没有快照时 prev 一定在范围内；出错说明状态机/日志不一致。
		r.err = err
		return
	}
	entries, err := r.storage.Entries(p.Next, last+1)
	if err != nil {
		r.err = err
		return
	}
	r.send(Message{
		Type: MsgAppend, To: peer, Term: r.term,
		LogIndex: prev, LogTerm: prevTerm,
		Entries: entries, Commit: r.commit,
	})
}

func (r *Raft) send(msg Message) {
	msg.From = r.cfg.ID
	r.outbox = append(r.outbox, msg)
}

func (r *Raft) handleVote(msg Message) {
	if msg.Term < r.term || !r.hasPeerLocked(msg.From) {
		r.send(Message{Type: MsgVoteResp, To: msg.From, Term: r.term})
		return
	}
	lastIdx, lastTerm := r.lastLog()
	upToDate := msg.LogTerm > lastTerm || (msg.LogTerm == lastTerm && msg.LogIndex >= lastIdx)
	canVote := r.votedFor == 0 || r.votedFor == msg.From
	if canVote && upToDate {
		r.votedFor = msg.From
		if err := r.persist(); err != nil {
			r.err = err
			return
		}
		r.resetElection()
		r.send(Message{Type: MsgVoteResp, To: msg.From, Term: r.term, Success: true})
		return
	}
	r.send(Message{Type: MsgVoteResp, To: msg.From, Term: r.term})
}

func (r *Raft) handleVoteResp(msg Message) {
	if r.state != Candidate || msg.Term != r.term {
		return
	}
	if msg.Success && r.hasPeerLocked(msg.From) {
		r.votes[msg.From] = true
	}
	if len(r.votes) >= r.quorum() {
		r.becomeLeader()
	}
}

func (r *Raft) handleAppend(msg Message) {
	if msg.Term < r.term {
		r.send(Message{Type: MsgAppendResp, To: msg.From, Term: r.term})
		return
	}
	// AppendEntries 来自合法 leader：无条件转为 follower 并重置选举计时。
	r.state = Follower
	r.leader = msg.From
	r.resetElection()

	last, err := r.storage.LastIndex()
	if err != nil {
		r.err = err
		return
	}
	if msg.LogIndex > last {
		r.send(Message{Type: MsgAppendResp, To: msg.From, Term: r.term, LogIndex: last})
		return
	}
	if msg.LogIndex > 0 {
		term, err := r.storage.Term(msg.LogIndex)
		if err != nil || term != msg.LogTerm {
			r.send(Message{Type: MsgAppendResp, To: msg.From, Term: r.term, LogIndex: last})
			return
		}
	}

	for i, e := range msg.Entries {
		if e.Index > last+1 {
			r.send(Message{Type: MsgAppendResp, To: msg.From, Term: r.term, LogIndex: last})
			return
		}
		if e.Index <= last {
			term, err := r.storage.Term(e.Index)
			if err != nil {
				r.err = err
				return
			}
			if term == e.Term {
				continue
			}
			if err := r.storage.Truncate(e.Index); err != nil {
				r.err = err
				return
			}
		}
		if err := r.storage.Append(msg.Entries[i:]); err != nil {
			r.err = err
			return
		}
		break
	}

	last, err = r.storage.LastIndex()
	if err != nil {
		r.err = err
		return
	}
	if msg.Commit > r.commit {
		nc := msg.Commit
		if nc > last {
			nc = last
		}
		if nc > r.commit {
			r.commit = nc
			if err := r.persist(); err != nil {
				r.err = err
				return
			}
			r.applyCommitted()
		}
	}
	r.send(Message{Type: MsgAppendResp, To: msg.From, Term: r.term, Success: true, LogIndex: last})
}

// handleSnapshot 处理 leader 发来的 InstallSnapshot。
// 先恢复状态机，再落快照并丢弃日志后缀；这样崩溃后即使日志不完整，
// 也能从快照恢复到一个一致的状态。
func (r *Raft) handleSnapshot(msg Message) {
	if msg.Term < r.term {
		r.send(Message{Type: MsgSnapshotResp, To: msg.From, Term: r.term})
		return
	}
	if msg.Snapshot == nil {
		return
	}
	snap := *msg.Snapshot
	if snap.Index <= r.applied {
		r.send(Message{Type: MsgSnapshotResp, To: msg.From, Term: r.term, Success: true, LogIndex: r.applied})
		return
	}
	restorer, ok := r.sm.(Snapshotter)
	if !ok {
		r.err = ErrNoSnapshotter
		return
	}
	if err := restorer.Restore(snap.Data); err != nil {
		r.err = fmt.Errorf("raft: restore snapshot: %w", err)
		return
	}
	if err := r.storage.SaveSnapshot(snap); err != nil {
		r.err = err
		return
	}
	// 快照是权威状态；丢弃快照之后的旧日志后缀，后续由 leader 重新复制。
	if err := r.storage.Truncate(snap.Index + 1); err != nil {
		r.err = err
		return
	}
	r.snapIndex = snap.Index
	r.snapTerm = snap.Term
	r.applied = snap.Index
	r.state = Follower
	r.leader = msg.From
	r.resetElection()
	if r.commit < snap.Index {
		r.commit = snap.Index
		if err := r.persist(); err != nil {
			r.err = err
			return
		}
	}
	r.send(Message{Type: MsgSnapshotResp, To: msg.From, Term: r.term, Success: true, LogIndex: snap.Index})
}

func (r *Raft) handleAppendResp(msg Message) {
	if msg.Term > r.term {
		r.becomeFollower(msg.Term, 0)
		return
	}
	if r.state != Leader || msg.Term != r.term {
		return
	}
	p := r.progress[msg.From]
	if p == nil {
		return
	}
	if msg.Success {
		if msg.LogIndex > p.Match {
			p.Match = msg.LogIndex
			p.Next = p.Match + 1
		}
		r.advanceCommit()
		if last, err := r.storage.LastIndex(); err == nil && p.Next <= last {
			r.sendAppend(msg.From)
		}
		return
	}
	if p.Next > 1 {
		p.Next--
	}
	r.sendAppend(msg.From)
}

// advanceCommit 找到满足多数派 Match 且 Term 为当前 term 的最大 N。
// Raft 不允许仅凭旧 term 的多数派直接提交，必须等当前 term 的条目。
func (r *Raft) advanceCommit() {
	last, err := r.storage.LastIndex()
	if err != nil {
		r.err = err
		return
	}
	for n := last; n > r.commit; n-- {
		term, err := r.storage.Term(n)
		if err != nil {
			continue
		}
		if term != r.term {
			continue
		}
		count := 0
		for _, p := range r.progress {
			if p.Match >= n {
				count++
			}
		}
		if count >= r.quorum() {
			r.commit = n
			if err := r.persist(); err != nil {
				r.err = err
				return
			}
			r.applyCommitted()
			for _, p := range r.peers {
				if p != r.cfg.ID {
					r.sendAppend(p)
				}
			}
			return
		}
	}
}

func (r *Raft) applyConfChangeLocked(data []byte) error {
	var cc confChange
	if err := json.Unmarshal(data, &cc); err != nil {
		return fmt.Errorf("raft: decode conf change: %w", err)
	}
	if cc.ID == 0 {
		return errors.New("raft: conf change with zero peer ID")
	}
	if cc.Add {
		if !r.hasPeerLocked(cc.ID) {
			r.peers = append(r.peers, cc.ID)
			sort.Slice(r.peers, func(i, j int) bool { return r.peers[i] < r.peers[j] })
			if err := r.storage.SaveConfig(r.peers); err != nil {
				return err
			}
			if r.state == Leader {
				last, err := r.storage.LastIndex()
				if err != nil {
					return err
				}
				r.progress[cc.ID] = &Progress{Next: last + 1, State: Probe}
				r.sendAppend(cc.ID)
			}
		}
	} else {
		if cc.ID == r.cfg.ID {
			// ChangeMembership 已经禁止移除 leader 自身；这里防御旧日志。
			r.state = Follower
			r.leader = 0
		}
		out := r.peers[:0]
		for _, p := range r.peers {
			if p != cc.ID {
				out = append(out, p)
			}
		}
		r.peers = out
		delete(r.progress, cc.ID)
		if err := r.storage.SaveConfig(r.peers); err != nil {
			return err
		}
	}
	r.changing = false
	return nil
}

func (r *Raft) applyCommitted() {
	if r.commit <= r.applied {
		return
	}
	entries, err := r.storage.Entries(r.applied+1, r.commit+1)
	if err != nil {
		r.err = err
		return
	}
	var normal []LogEntry
	for _, e := range entries {
		switch e.Type {
		case EntryConfChange:
			if err := r.applyConfChangeLocked(e.Data); err != nil {
				r.err = err
				return
			}
		case EntryNormal, EntryNoop:
			normal = append(normal, e)
		}
	}
	if len(normal) > 0 {
		r.sm.Apply(normal)
	}
	r.applied = r.commit
	// 广播 applied 变化：关闭旧 channel，等待者被唤醒后重新检查 applied。
	close(r.applyCh)
	r.applyCh = make(chan struct{})

	if r.cfg.SnapshotThreshold > 0 && r.applied-r.snapIndex >= r.cfg.SnapshotThreshold {
		if _, ok := r.sm.(Snapshotter); ok {
			if err := r.snapshotLocked(); err != nil {
				r.err = err
			}
		}
	}
}

// Barrier 在 leader 上追加一条 noop 并等待它 apply，作为读屏障。
//
// 这不是 ReadIndex：它会多写一条日志；但能保证读之前所有已提交写
// 都已反映到本地状态机，适合先实现正确性，再优化成 ReadIndex/Lease Read。
func (r *Raft) Barrier(timeout time.Duration) error {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return ErrStopped
	}
	if r.err != nil {
		err := r.err
		r.mu.Unlock()
		return err
	}
	if r.state != Leader {
		r.mu.Unlock()
		return ErrNotLeader
	}
	idx, err := r.appendEntry(EntryNoop, nil)
	r.mu.Unlock()
	if err != nil {
		return err
	}
	return r.WaitApplied(idx, timeout)
}

// WaitApplied 等待 applied >= index，或节点停止/出错/超时。
// 调用方通常先 Propose 拿到 index，再等待状态机应用完成。
func (r *Raft) WaitApplied(index uint64, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		r.mu.Lock()
		if r.applied >= index {
			r.mu.Unlock()
			return nil
		}
		if r.err != nil {
			err := r.err
			r.mu.Unlock()
			return err
		}
		if r.stopped {
			r.mu.Unlock()
			return ErrStopped
		}
		ch := r.applyCh
		r.mu.Unlock()
		select {
		case <-ch:
		case <-timer.C:
			return ErrTimeout
		}
	}
}

// Snapshot 把当前 applied 状态导出为快照，并压缩 <= index 的日志。
// 状态机必须实现 Snapshotter；没有实现时返回 ErrNoSnapshotter。
func (r *Raft) Snapshot() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshotLocked()
}

// snapshotLocked 要求调用方已持有 r.mu；自动快照也从 applyCommitted 走这里。
func (r *Raft) snapshotLocked() error {
	if r.stopped {
		return ErrStopped
	}
	if r.err != nil {
		return r.err
	}
	if r.applied == 0 || r.applied <= r.snapIndex {
		return nil
	}
	ss, ok := r.sm.(Snapshotter)
	if !ok {
		return ErrNoSnapshotter
	}
	data, err := ss.Snapshot()
	if err != nil {
		return fmt.Errorf("raft: create snapshot: %w", err)
	}
	term, err := r.storage.Term(r.applied)
	if err != nil {
		return err
	}
	snap := Snapshot{Index: r.applied, Term: term, Data: data}
	if err := r.storage.SaveSnapshot(snap); err != nil {
		return err
	}
	r.snapIndex = snap.Index
	r.snapTerm = snap.Term
	return nil
}

// SnapshotIndex 返回最近一次快照覆盖的日志索引。
func (r *Raft) SnapshotIndex() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapIndex
}
