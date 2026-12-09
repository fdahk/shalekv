// Package lsm implements a leveled LSM-tree key-value storage engine.
//
// The write path appends to a CRC-protected WAL, inserts into a skiplist
// memtable, freezes full memtables and flushes them into immutable SSTables.
// SSTables contain data blocks, an index block, a per-table bloom filter and a
// checksummed footer. A JSON manifest is replaced atomically (temp file +
// rename + directory fsync) to record the current file set.
//
// Reads check the mutable memtable, the immutable memtable, L0 newest-first,
// then binary-search one file per deeper level. Point lookups consult bloom
// filters and the shared LRU block cache. Iterators merge all sources and
// filter versions by a snapshot sequence number.
//
// Compaction is leveled: L0 is compacted when its file count reaches the
// trigger, and deeper levels are compacted when they exceed their byte target.
// Compaction drops versions older than the oldest live snapshot and removes
// tombstones when no lower level can contain an older value.
//
// Iterators pin a read state and hold a read lock on the active memtable;
// callers must Close them promptly. Close snapshots and iterators before
// DB.Close.
//
// The package is a teaching-grade engine: it favors clear correctness
// boundaries over production features. Known limitations: writes are
// serialized by one mutex and there is no group commit; SSTable readers stay
// open for the DB lifetime; compaction is single-threaded; there is no block
// compression or write-stall controller; and the manifest is a full JSON
// snapshot rather than an append-only edit log.
package lsm
