// Package shard maps keys to shards and shards to Raft groups.
//
// M4 scope is deliberately small: a static shard count and consistent hashing
// with virtual nodes. There is no automatic split/merge and no PD-style
// scheduler. The Router is the only component the command layer needs.
//
// Status: placeholder (M4).
package shard

// Router decides which shard owns a key.
type Router interface {
	// ShardFor returns the shard index for key. It must be deterministic.
	ShardFor(key []byte) int
	// Shards reports the configured shard count.
	Shards() int
}
