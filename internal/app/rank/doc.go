// Package rank implements the leaderboard application (M2.5).
//
// Design: a score-bucket key plus ordered scan builds a sorted index without a
// Redis ZSet. Updates write the member score and adjust bucket counters under
// CAS; TopN queries walk buckets from high to low.
//
// Planned API:
//   - New(engine, Config) (*Service, error)
//   - Update(member string, score int64) error
//   - Top(n int) ([]Entry, error)
//
// Status: placeholder.
package rank
