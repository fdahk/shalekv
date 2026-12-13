package lsm

import "time"

// SyncMode 控制 WAL 何时执行 fsync。
type SyncMode int

const (
	// SyncAlways：写返回前先 fsync WAL，可靠但吞吐受单次 fsync 延迟限制。
	SyncAlways SyncMode = iota
	// SyncInterval：后台按固定间隔 fsync，崩溃时可能丢最后一个间隔内的写。
	SyncInterval
	// SyncNever：完全交给操作系统调度，吞吐最高但故障时可能丢尾部数据。
	SyncNever
)

// Options 配置一个 DB 实例。
type Options struct {
	Dir string

	// MemTableSize 是单个 memtable 的近似内存预算。
	MemTableSize int
	// BlockSize 是 SSTable 数据块的目标未压缩大小。
	BlockSize int
	// BloomBitsPerKey 控制 SSTable Bloom 过滤器的误判率：位数越多误判越低，
	// 但每个 key 占用的内存和 SST 空间也越大。
	BloomBitsPerKey int
	// BlockCacheSize 是共享 SSTable block cache 的字节预算；负值表示禁用缓存。
	BlockCacheSize int64

	// L0CompactionTrigger 是触发 L0 compaction 的文件数阈值。
	L0CompactionTrigger int
	// LevelBaseSize 是 L1 的目标字节大小，更深层按 LevelMultiplier 递增。
	LevelBaseSize   int64
	LevelMultiplier int
	// MaxLevels 包含 L0；例如 7 表示 L0..L6。
	MaxLevels int
	// TargetFileSize 是 flush 与 compaction 输出文件的目标大小。
	TargetFileSize int64

	SyncMode     SyncMode
	SyncInterval time.Duration

	// GroupCommitWindow 是 group commit leader 在 fsync 前的等待窗口。
	// 窗口内到达的写会合并进同一轮 fsync，提高并发吞吐，但会增加单次写延迟；
	// 0 表示不等待。默认 0，避免单写场景被无谓拖慢。
	GroupCommitWindow time.Duration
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

// maxBytesForLevel 返回某一层的目标字节数。L0 由文件数控制而不是字节数，
// 因此这里返回 0。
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
