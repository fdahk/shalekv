// Package seckill implements the flash-sale application (M2.5).
//
// Design: a self-built token bucket admits requests, then an atomic CAS on the
// stock key performs the reservation. There is no read-modify-write window and
// no external middleware. A request ID makes retries idempotent.
//
// Planned API:
//   - New(engine, Config) (*Service, error)
//   - Reserve(userID, requestID string) (Result, error)
//   - metrics: TPS, sold-out rate, oversell (must stay zero)
//
// Status: placeholder.
package seckill
