// Package dfs implements mini-DFS metadata (M2.7, optional).
//
// Design: the metadata layer (path -> inode -> block map), leases and crash
// recovery all use the self-built KV; data blocks live in a local directory or
// MinIO. This mirrors why JuiceFS uses TiKV/Redis as its metadata engine.
//
// Planned API:
//   - New(engine, Config) (*Service, error)
//   - metadata operations: create, list, rename, delete, lookup
//
// Status: placeholder; must not delay M1-M4.
package dfs
