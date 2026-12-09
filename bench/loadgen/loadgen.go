// Package loadgen implements shalekv's self-built workload generator.
//
// Requirements from docs/规划/06-量化验证与实验设计.md: uniform and Zipf key
// distributions, configurable read/write ratio and value size, fixed
// concurrency, per-operation latency histograms (P50/P99/P999), and an error
// counter for fault-injection runs.
//
// Status: placeholder (M1a).
package loadgen

import (
	"errors"
	"time"
)

// ErrNotImplemented is returned until the M1a generator lands.
var ErrNotImplemented = errors.New("bench/loadgen: not implemented (planned M1a)")

// Workload describes one reproducible experiment.
type Workload struct {
	Keys         int
	ValueSize    int
	Concurrency  int
	Duration     time.Duration
	Distribution string  // "uniform" or "zipf"
	ReadRatio    float64 // 0 = write-only, 1 = read-only
}

// Result is the raw counter set behind one report row.
type Result struct {
	Ops    uint64
	Errors uint64
	P50    time.Duration
	P99    time.Duration
	P999   time.Duration
}

// Run executes w and returns its raw measurements.
func Run(w Workload) (Result, error) {
	_ = w
	return Result{}, ErrNotImplemented
}
