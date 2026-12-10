// Package dfs 实现 mini-DFS 元数据层（M2.7，可选）。
//
// 设计：路径 → inode → 块映射、租约与崩溃恢复全部使用自研 KV；数据块放
// 本地目录或 MinIO。这正好对应 JuiceFS 用 TiKV/Redis 做元数据引擎、3FS
// 自带 KV 引擎的架构选择。
//
// 计划 API：
//   - New(engine, Config) (*Service, error)
//   - 元数据操作：create、list、rename、delete、lookup
//
// 状态：占位；不得挤占 M1-M4 主线。
package dfs
