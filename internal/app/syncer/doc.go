// Package syncer 实现数据同步引擎（M2.6，可选）。
//
// 设计：一个最小版 rclone，状态全部放自研 KV：checkpoint 用于断点续传，
// checksum 用于校验，任务元数据用于拆分，重试状态用于错误分类。重点不是
// “搬文件”，而是验证引擎能否可靠地保存同步状态。
//
// 计划 API：
//   - New(engine, Config) (*Service, error)
//   - Run(ctx context.Context) (Report, error)
//
// 状态：占位；不得挤占 M1-M4 主线。
package syncer
