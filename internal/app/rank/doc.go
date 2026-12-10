// Package rank 实现排行榜应用（M2.5）。
//
// 设计：用“分数桶 key + 有序遍历”构造排序索引，不引入 Redis ZSet。
// 更新时写成员分数并调整桶计数，用 CAS 保证并发安全；TopN 从高到低
// 遍历桶，再在桶内取前 N 个成员。
//
// 计划 API：
//   - New(engine, Config) (*Service, error)
//   - Update(member string, score int64) error
//   - Top(n int) ([]Entry, error)
//
// 状态：占位。
package rank
