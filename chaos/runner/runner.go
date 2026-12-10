// Package runner 驱动 shalekv 的故障注入循环。
//
// M3 验收线：50 次随机故障（kill -9 leader/follower、重启、网络分区）、
// 重新选主 ≤1s、客户端错误率 <1%、每次恢复后逐 key 一致性校验。
//
// 状态：占位（M3）。
package runner

import (
	"errors"
	"time"
)

// ErrNotImplemented 在 M3 runner 落地前返回。
var ErrNotImplemented = errors.New("chaos/runner: not implemented (planned M3)")

// Action 是一种要注入的故障。
type Action string

const (
	KillLeader       Action = "kill-leader"
	KillFollower     Action = "kill-follower"
	RestartNode      Action = "restart-node"
	NetworkPartition Action = "network-partition"
)

// Config 描述一轮故障注入实验。
type Config struct {
	Nodes    []string
	Actions  []Action
	Rounds   int
	Interval time.Duration
}

// Report 是一轮实验的原始结果。
type Report struct {
	Rounds          int
	Elections       int
	Inconsistencies int
}

// Run 执行 cfg 并返回报告。
func Run(cfg Config) (Report, error) {
	_ = cfg
	return Report{}, ErrNotImplemented
}
