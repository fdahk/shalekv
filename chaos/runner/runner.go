// Package runner drives shalekv's fault-injection loops.
//
// M3 acceptance: 50 random faults (kill -9 leader/follower, restart, network
// partition), re-election within 1s, client error rate below 1%, and a full
// key-by-key consistency check after every recovery.
//
// Status: placeholder (M3).
package runner

import (
	"errors"
	"time"
)

// ErrNotImplemented is returned until the M3 runner lands.
var ErrNotImplemented = errors.New("chaos/runner: not implemented (planned M3)")

// Action is one fault to inject.
type Action string

const (
	KillLeader       Action = "kill-leader"
	KillFollower     Action = "kill-follower"
	RestartNode      Action = "restart-node"
	NetworkPartition Action = "network-partition"
)

// Config describes one fault-injection campaign.
type Config struct {
	Nodes    []string
	Actions  []Action
	Rounds   int
	Interval time.Duration
}

// Report is the raw outcome of a campaign.
type Report struct {
	Rounds          int
	Elections       int
	Inconsistencies int
}

// Run executes cfg and returns its report.
func Run(cfg Config) (Report, error) {
	_ = cfg
	return Report{}, ErrNotImplemented
}
