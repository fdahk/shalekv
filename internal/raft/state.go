package raft

// State 是 Raft 节点的角色。
type State uint8

const (
	// Follower 被动接收日志与投票请求。
	Follower State = iota
	// Candidate 正在竞选 leader。
	Candidate
	// Leader 处理客户端写并复制日志。
	Leader
)

// ProgressState 是 leader 视角下某个 follower 的复制状态。
type ProgressState uint8

const (
	// Probe 每次只发一条，直到 follower 匹配上。
	Probe ProgressState = iota
	// Replicate 乐观地流式复制。
	Replicate
	// ProgressSnapshot 表示 follower 落后太多，需要发快照。
	ProgressSnapshot
)

// HardState 必须在发送任何依赖它的消息之前持久化。
type HardState struct {
	Term     uint64
	VotedFor uint64 // 0 表示尚未投票
	Commit   uint64
}

// Progress 是 leader 对某个 follower 的复制进度视图。
type Progress struct {
	Match uint64
	Next  uint64
	State ProgressState
}
