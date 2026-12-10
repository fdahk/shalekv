package raft

// EntryType 是 Raft 日志条目的类型。
type EntryType uint8

const (
	// EntryNormal 携带状态机命令。
	EntryNormal EntryType = iota
	// EntryConfChange 携带成员变更。
	EntryConfChange
	// EntryNoop 由新 leader 追加，用来间接提交旧 term 的日志。
	EntryNoop
)

// LogEntry 是一条复制日志，Index 从 1 开始。
type LogEntry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// LogStore 是 Raft 日志的持久化边界。实现必须在返回前保证 Append/Truncate
// 已经持久化，否则崩溃后可能选出一个日志更旧的 leader。
type LogStore interface {
	FirstIndex() (uint64, error)
	LastIndex() (uint64, error)
	Term(index uint64) (uint64, error)
	Entries(lo, hi uint64) ([]LogEntry, error)
	Append(entries []LogEntry) error
	Truncate(index uint64) error
}
