package lsm

import "time"

// SyncMode controls when the WAL is fsynced.
type SyncMode int

const (
	// SyncAlways fsyncs the WAL before a write returns.
	SyncAlways SyncMode = iota
	// SyncInterval fsyncs the WAL periodically in the background.
	SyncInterval
	// SyncNever leaves fsync to the operating system.
	SyncNever
)

// Options configures a DB.
type Options struct {
	Dir string

	// MemTableSize is the approximate memory budget of one memtable.
	MemTableSize int
	// BlockSize is the target uncompressed data block size in an SSTable.
	BlockSize int
	// BloomBitsPerKey controls the false-positive rate of SSTable bloom filters.
	BloomBitsPerKey int
	// BlockCacheSize is the byte budget of the shared SSTable block cache.
	// A negative value disables the cache.
	BlockCacheSize int64

	// L0CompactionTrigger is the L0 file count that starts a compaction.
	L0CompactionTrigger int
	// LevelBaseSize is the target byte size of L1; deeper levels grow by
	// LevelMultiplier.
	LevelBaseSize   int64
	LevelMultiplier int
	// MaxLevels includes L0. Seven means L0..L6.
	MaxLevels int
	// TargetFileSize is the target output file size of flush and compaction.
	TargetFileSize int64

	SyncMode     SyncMode
	SyncInterval time.Duration
}

func (o Options) withDefaults() Options {
	if o.MemTableSize <= 0 {
		o.MemTableSize = 4 << 20
	}
	if o.BlockSize <= 0 {
		o.BlockSize = 4 << 10
	}
	if o.BloomBitsPerKey <= 0 {
		o.BloomBitsPerKey = 10
	}
	if o.BlockCacheSize == 0 {
		o.BlockCacheSize = 8 << 20
	}
	if o.L0CompactionTrigger <= 0 {
		o.L0CompactionTrigger = 4
	}
	if o.LevelBaseSize <= 0 {
		o.LevelBaseSize = 10 << 20
	}
	if o.LevelMultiplier <= 1 {
		o.LevelMultiplier = 10
	}
	if o.MaxLevels <= 0 {
		o.MaxLevels = 7
	}
	if o.TargetFileSize <= 0 {
		o.TargetFileSize = 2 << 20
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = time.Second
	}
	return o
}

// maxBytesForLevel returns the target size of a level. L0 is governed by file
// count instead, so it returns zero.
func (o Options) maxBytesForLevel(level int) int64 {
	if level <= 0 {
		return 0
	}
	n := o.LevelBaseSize
	for i := 1; i < level; i++ {
		n *= int64(o.LevelMultiplier)
	}
	return n
}
