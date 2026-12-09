package lsm

import "errors"

var (
	// ErrNotFound is returned when a key does not exist or is expired.
	ErrNotFound = errors.New("lsm: key not found")
	// ErrClosed is returned after the DB has been closed.
	ErrClosed = errors.New("lsm: database closed")
	// ErrLocked is returned when another process holds the DB lock.
	ErrLocked = errors.New("lsm: database locked by another process")
	// ErrCorruption marks an unrecoverable on-disk inconsistency.
	ErrCorruption = errors.New("lsm: corruption")
)
