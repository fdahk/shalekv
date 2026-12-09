// Package raft will implement shalekv's self-built Raft consensus core.
//
// Status: placeholder. The minimal implementation (election, log replication,
// commit) starts in 2027-01 and runs in parallel with M1b/M2; the complete
// implementation (snapshot, membership change, ReadIndex) is M3.
//
// Planned file split, aligned with docs/技术文档/Raft/00-Raft实现总览与对比.md:
//
//	state.go        term/vote/commit/apply
//	log.go          entries, append, truncate, match
//	election.go     timeout, vote, become leader
//	replication.go  AppendEntries, next/match, batching
//	persist.go      hard state + log + snapshot persistence
//	snapshot.go     create/install/truncate
//	membership.go   add/remove/learner, joint consensus
//	readindex.go    ReadIndex / lease read
//	transport.go    RPC client/server
//	node.go         external interface: Propose, Ready, Step
package raft
