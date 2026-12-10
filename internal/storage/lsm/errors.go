package lsm

import "errors"

var (
	// ErrNotFound：key 不存在或已过期。
	ErrNotFound = errors.New("lsm: key not found")
	// ErrClosed：DB 已经关闭。
	ErrClosed = errors.New("lsm: database closed")
	// ErrLocked：另一个进程持有 DB 目录锁。
	ErrLocked = errors.New("lsm: database locked by another process")
	// ErrCorruption：磁盘数据出现不可恢复的不一致。
	ErrCorruption = errors.New("lsm: corruption")
)
