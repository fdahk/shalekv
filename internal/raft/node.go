package raft

import "errors"

// ErrNotImplemented 表示 Ready/Advance 驱动封装尚未实现。
// 核心 Raft 已由 NewRaft 提供；Node 只是更高层的批处理接口。
var ErrNotImplemented = errors.New("raft: Ready/Advance wrapper not implemented; use NewRaft")

// Config 是单个 Raft 节点的静态配置。
type Config struct {
	ID    uint64
	Peers []uint64
	// Dir 存放 HardState、日志条目与快照。
	Dir string
	// ElectionTick/HeartbeatTick 以逻辑 tick 计数，具体时长由驱动方决定。
	ElectionTick  int
	HeartbeatTick int
	// SnapshotThreshold >0 时，每 applied 增长 N 条自动创建快照并压缩日志。
	SnapshotThreshold uint64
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

// Message 是一条 Raft RPC。不同消息类型使用其中不同字段：
//   - Vote：LogIndex/LogTerm 表示候选人的最后一条日志；
//   - Append：LogIndex/LogTerm 表示 prevLog，Entries 为待复制日志；
//   - AppendResp：Success/LogIndex 表示复制结果与 follower 的匹配位置。
type Message struct {
	Type     MessageType
	From     uint64
	To       uint64
	Term     uint64
	LogIndex uint64
	LogTerm  uint64
	Entries  []LogEntry
	Commit   uint64
	Success  bool
	Snapshot *Snapshot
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

// NewNode 创建 Ready 风格的 Raft 节点封装；当前请直接使用 NewRaft。
func NewNode(cfg Config) (Node, error) {
	return nil, ErrNotImplemented
}
