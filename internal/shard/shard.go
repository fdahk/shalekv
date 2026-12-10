// Package shard 负责把 key 映射到分片，再把分片映射到 Raft 组。
//
// M4 的范围刻意很小：静态分片数 + 带虚拟节点的一致性哈希；不做自动分裂/
// 合并，也不做 PD 式全局调度器。命令层只需要 Router 这一个接口。
//
// 状态：占位（M4）。
package shard

// Router 决定一个 key 属于哪个分片。
type Router interface {
	// ShardFor 返回 key 的分片下标，必须保证同一 key 始终得到相同结果。
	ShardFor(key []byte) int
	// Shards 返回配置的分片数。
	Shards() int
}
