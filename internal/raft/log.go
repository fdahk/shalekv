package raft

// EntryType classifies a Raft log entry.
type EntryType uint8

const (
	// EntryNormal carries a state-machine command.
	EntryNormal EntryType = iota
	// EntryConfChange carries a membership change.
	EntryConfChange
	// EntryNoop is appended by a new leader to commit entries from old terms.
	EntryNoop
)

// LogEntry is one replicated log entry. Index is 1-based.
type LogEntry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// LogStore is the persistence boundary for the Raft log. Implementations must
// make Append and Truncate durable before returning.
type LogStore interface {
	FirstIndex() (uint64, error)
	LastIndex() (uint64, error)
	Term(index uint64) (uint64, error)
	Entries(lo, hi uint64) ([]LogEntry, error)
	Append(entries []LogEntry) error
	Truncate(index uint64) error
}
