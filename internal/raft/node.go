package raft

import "errors"

// ErrNotImplemented is returned until the minimal Raft implementation lands.
var ErrNotImplemented = errors.New("raft: not implemented (planned 2027-01)")

// Config is the static configuration of one Raft node.
type Config struct {
	ID    uint64
	Peers []uint64
	// Dir stores HardState, log entries and snapshots.
	Dir string
	// ElectionTick and HeartbeatTick are measured in logical ticks.
	ElectionTick  int
	HeartbeatTick int
}

// MessageType enumerates Raft RPC payloads.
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

// Message is one Raft RPC. Fields are filled in as M3 lands.
type Message struct {
	Type MessageType
	From uint64
	To   uint64
	Term uint64
}

// SoftState is volatile leader information that is not persisted.
type SoftState struct {
	Lead  uint64
	State State
}

// Snapshot is a point-in-time state-machine image.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Ready groups the work a node must persist, send and apply before advancing.
type Ready struct {
	SoftState        *SoftState
	HardState        HardState
	Entries          []LogEntry
	CommittedEntries []LogEntry
	Snapshot         *Snapshot
}

// Node is the external interface of one Raft group.
type Node interface {
	// Propose appends a client command to the log.
	Propose(data []byte) error
	// Step feeds one received message into the state machine.
	Step(msg Message) error
	// Ready returns the next batch of work.
	Ready() <-chan Ready
	// Advance signals that the previous Ready batch has been processed.
	Advance()
	// Stop releases the node's resources.
	Stop()
}

// NewNode creates a Raft node. The implementation is planned for M3.
func NewNode(cfg Config) (Node, error) {
	return nil, ErrNotImplemented
}
