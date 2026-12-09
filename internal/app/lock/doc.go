// Package lock implements the lease-based distributed lock (M2.5).
//
// Design: acquire with a CAS that writes owner plus expiry, renew by CAS after
// checking the owner, and release by CAS-delete only when the owner matches.
// A fencing token is returned to the caller so protected resources can reject
// writes from an expired holder.
//
// Planned API:
//   - New(engine, Config) (*Service, error)
//   - Acquire(key, owner string, ttl time.Duration) (token uint64, err error)
//   - Renew(key, owner string, token uint64, ttl time.Duration) error
//   - Release(key, owner string, token uint64) error
//
// Status: placeholder.
package lock
