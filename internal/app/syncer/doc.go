// Package syncer implements the data sync engine (M2.6, optional).
//
// Design: it is a minimal rclone whose state lives in the self-built KV:
// checkpoints for resume, checksums for verification, task metadata for
// splitting, and retry state for error classification.
//
// Planned API:
//   - New(engine, Config) (*Service, error)
//   - Run(ctx context.Context) (Report, error)
//
// Status: placeholder; must not delay M1-M4.
package syncer
