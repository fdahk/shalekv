// Package raft 将实现 shalekv 自研的 Raft 共识核心。
//
// 状态：占位。最小实现（选举、日志复制、提交）计划 2027-01 启动，与 M1b/M2
// 并行；完整实现（快照、成员变更、ReadIndex）在 M3。
//
// 规划的文件划分与 docs/技术文档/Raft/00-Raft实现总览与对比.md 对齐：
//
//	state.go        任期/投票/提交/应用
//	log.go          日志条目、追加、截断、匹配
//	election.go     超时、投票、成为 leader
//	replication.go  AppendEntries、next/match、批处理
//	persist.go      hard state + log + snapshot 持久化
//	snapshot.go     创建/安装/截断快照
//	membership.go   增删节点/learner、联合共识
//	readindex.go    ReadIndex / lease read
//	transport.go    RPC 客户端/服务端
//	node.go         对外接口：Propose、Ready、Step
package raft
