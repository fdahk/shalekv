// Package app hosts the business applications built on top of the self-built
// KV engine: seckill, ranking, lease-based lock, the data sync engine and
// mini-DFS metadata.
//
// Applications are consumers of the engine, not part of it: they may only use
// the KV capability surface (CAS, TTL, ordered scan, snapshots) and must not
// import a concrete storage implementation.
//
// Status: placeholders (M2.5 for seckill/rank/lock, M2.6/M2.7 for sync/dfs).
package app

// Service is the lifecycle contract implemented by every application module.
type Service interface {
	Start() error
	Stop() error
}
