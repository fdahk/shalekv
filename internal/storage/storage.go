// Package storage 是 shalekv 的存储内核层。
//
// 上层（command/server/raft/app）只依赖这个包，不直接 import 具体引擎实现。
// 这样以后在 LSM 外面套一层 Raft 状态机时，不需要改所有调用点。
//
// 单机引擎实现位于 internal/storage/lsm；下面的别名是对外稳定门面。
package storage

import "shalekv/internal/storage/lsm"

// Engine 是本地 KV 引擎。
type Engine = lsm.DB

// Options 配置一个引擎实例。
type Options = lsm.Options

// SyncMode 控制 WAL 何时执行 fsync。
type SyncMode = lsm.SyncMode

// Stats 是某一时刻的引擎统计快照。
type Stats = lsm.Stats

// Batch 是一组原子写入；与 CASBatch 配合可实现“条件写 + 多 key 更新”。
type Batch = lsm.Batch

// Iterator 遍历有序 key 区间；调用方必须 Close。
type Iterator = lsm.Iterator

// Snapshot 是固定在某个序列号上的一致性读视图。
type Snapshot = lsm.Snapshot

const (
	// SyncAlways：写返回前先 fsync WAL。
	SyncAlways = lsm.SyncAlways
	// SyncInterval：后台按间隔 fsync。
	SyncInterval = lsm.SyncInterval
	// SyncNever：交给操作系统调度。
	SyncNever = lsm.SyncNever
)

var (
	// ErrNotFound：key 不存在或已过期。
	ErrNotFound = lsm.ErrNotFound
	// ErrClosed：引擎已经关闭。
	ErrClosed = lsm.ErrClosed
	// ErrLocked：另一个进程持有引擎目录锁。
	ErrLocked = lsm.ErrLocked
	// ErrCorruption：磁盘数据出现不可恢复的不一致。
	ErrCorruption = lsm.ErrCorruption
)

// Open 打开（或创建）opts 指定的引擎目录。
func Open(opts Options) (*Engine, error) {
	return lsm.Open(opts)
}
