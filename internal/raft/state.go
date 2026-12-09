package raft

// State is the role of a Raft node.
type State uint8

const (
	// Follower passively accepts log entries and vote requests.
	Follower State = iota
	// Candidate is campaigning for leadership.
	Candidate
	// Leader handles client writes and replicates the log.
	Leader
)

// ProgressState is the replication state of one follower as seen by the leader.
type ProgressState uint8

const (
	// Probe sends one entry at a time until the follower matches.
	Probe ProgressState = iota
	// Replicate streams entries optimistically.
	Replicate
	// ProgressSnapshot streams a snapshot because the follower is too far behind.
	ProgressSnapshot
)

// HardState must be persisted before any message that depends on it is sent.
type HardState struct {
	Term     uint64
	VotedFor uint64 // 0 means no vote
	Commit   uint64
}

// Progress is the leader's view of one follower.
type Progress struct {
	Match uint64
	Next  uint64
	State ProgressState
}
