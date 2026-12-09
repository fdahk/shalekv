// Package resp implements the Redis Serialization Protocol (RESP) subset used
// by shalekv.
//
// The package is intentionally transport-free: it turns bytes into commands
// and replies back into bytes. Connection lifecycle, pipelining and
// half/sticky packet handling belong to internal/server.
//
// Planned for M1a:
//   - DecodeCommand: arrays of bulk strings (inline commands optional)
//   - Encode: simple string, error, integer, bulk string and array replies
//   - table-driven tests including malformed and truncated input
//
// Status: placeholder. The exported surface below fixes the package boundary;
// the parser and encoder are implemented in M1a.
package resp
