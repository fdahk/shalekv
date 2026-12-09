// Package storage is the storage-kernel layer of shalekv.
//
// Upper layers (command, server, raft, app) depend on this package instead of
// importing a concrete engine implementation. That keeps the LSM engine
// replaceable by a replicated state machine later without touching call sites.
//
// The single-node engine lives in internal/storage/lsm; the aliases below are
// the stable facade used by the rest of the repository.
package storage

import "shalekv/internal/storage/lsm"

// Engine is the local KV engine.
type Engine = lsm.DB

// Options configures an engine instance.
type Options = lsm.Options

// SyncMode controls when the WAL is fsynced.
type SyncMode = lsm.SyncMode

// Stats is a point-in-time snapshot of engine statistics.
type Stats = lsm.Stats

// Iterator walks an ordered key range. Callers must close it.
type Iterator = lsm.Iterator

// Snapshot is a consistent read view pinned at a sequence number.
type Snapshot = lsm.Snapshot

const (
	// SyncAlways fsyncs the WAL before a write returns.
	SyncAlways = lsm.SyncAlways
	// SyncInterval fsyncs the WAL periodically in the background.
	SyncInterval = lsm.SyncInterval
	// SyncNever leaves fsync to the operating system.
	SyncNever = lsm.SyncNever
)

var (
	// ErrNotFound is returned when a key does not exist or is expired.
	ErrNotFound = lsm.ErrNotFound
	// ErrClosed is returned after the engine has been closed.
	ErrClosed = lsm.ErrClosed
	// ErrLocked is returned when another process holds the engine lock.
	ErrLocked = lsm.ErrLocked
	// ErrCorruption marks an unrecoverable on-disk inconsistency.
	ErrCorruption = lsm.ErrCorruption
)

// Open opens (or creates) the engine in the directory configured in opts.
func Open(opts Options) (*Engine, error) {
	return lsm.Open(opts)
}
