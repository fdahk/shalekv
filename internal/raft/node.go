package raft

import "errors"

// ErrNotImplemented 在最小 Raft 实现落地前返回。
var ErrNotImplemented = errors.New("raft: not implemented (planned 2027-01)")

// Config 是单个 Raft 节点的静态配置。
type Config struct {
	ID    uint64
	Peers []uint64
	// Dir 存放 HardState、日志条目与快照。
	Dir string
	// ElectionTick/HeartbeatTick 以逻辑 tick 计数，具体时长由驱动方决定。
	ElectionTick  int
	HeartbeatTick int
}

// MessageType 是 Raft RPC 的类型。
type MessageType uint8

const (
	MsgHeartbeat MessageType = iota
	MsgAppend
	MsgAppendResp
	MsgVote
	MsgVoteResp
	MsgSnapshot
	MsgSnapshotResp
)

// Message 是一条 Raft RPC；字段会随 M3 实现逐步补齐。
type Message struct {
	Type MessageType
	From uint64
	To   uint64
	Term uint64
}

// SoftState 是不需要持久化的易变 leader 信息。
type SoftState struct {
	Lead  uint64
	State State
}

// Snapshot 是状态机某一时刻的镜像。
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Ready 把“必须持久化、必须发送、必须应用”的工作打包成一批，
// 调用方处理完并通过 Advance 告知节点后，节点才继续推进。
type Ready struct {
	SoftState        *SoftState
	HardState        HardState
	Entries          []LogEntry
	CommittedEntries []LogEntry
	Snapshot         *Snapshot
}

// Node 是单个 Raft 组的对外接口。
type Node interface {
	// Propose 把客户端命令追加到日志。
	Propose(data []byte) error
	// Step 把收到的一条消息送入状态机。
	Step(msg Message) error
	// Ready 返回下一批待处理工作。
	Ready() <-chan Ready
	// Advance 表示上一批 Ready 已经处理完成。
	Advance()
	// Stop 释放节点资源。
	Stop()
}

// NewNode 创建一个 Raft 节点；实现计划在 M3。
func NewNode(cfg Config) (Node, error) {
	return nil, ErrNotImplemented
}
