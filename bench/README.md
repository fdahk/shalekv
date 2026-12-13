# bench — 压测、对比与原始数据

本目录是量化验证体系的落点。纪律见 [`docs/项目方案/06-量化验证与实验设计.md`](../docs/项目方案/06-量化验证与实验设计.md):

- 「能跑」不算完成,每份结论必须有原始数据;
- 每轮实验只改一个变量,报告头部记录 CPU/内存/SSD/OS/Go 版本;
- 允许「我方落后」,但必须定位原因。

## 目录

| 路径 | 内容 | 状态 |
|---|---|---|
| `loadgen/` | 自研 load generator:均匀/Zipf 负载、读写比例、延迟分位、错误计数 | 已可用(M1a) |
| `compare/` | 独立 module:自研引擎 vs bbolt/Badger 的嵌入式 API 对比 | 已可用 |
| `amplification/` | 直接调用引擎,测读/写放大、flush/compaction 停顿与写 stall | 已可用(M1b) |
| `reports/` | 实验报告与原始数据(JSON),按里程碑归档 | 已建立 |

## 报告约定

- 文件名:`M1a-20261222-write-throughput.md`,原始数据放同名目录;
- 报告结构:环境、单一变量声明、参数、原始数据、图表、结论与下一步;
- 对比实验必须同机、同参数、同负载模型,并记录对照组版本。

## 索引

| 里程碑 | 报告 | 日期 | 结论摘要 |
|---|---|---|---|
| M1a | [RESP 基线](reports/M1a-20261210-resp-baseline.md) | 2026-12-10 | 写 74.6k ops/s、P99 683µs；kill -9 零丢失 |
| M1a | [LSM vs bbolt vs Badger](reports/M1a-20261210-engine-compare.md) | 2026-12-10 | LSM 写 1.28× Badger、4.20× bbolt；bbolt 热读最快；msync/fsync 不可横比 |
| M1b | [放大与停顿](reports/M1b-20261210-amplification.md) | 2026-12-10 | 写放大 4.53、读放大 5.02（纯 block 1.02）；单次维护停顿 21.25ms |
| M2 | [group commit](reports/M2-20261213-group-commit.md) | 2026-12-13 | SyncAlways 16 并发写 310→2,228 ops/s（7.18×），P50 49→6.8ms |
| M3 | [Raft 持久化](reports/M3-20261213-raft-storage.md) | 2026-12-13 | CRC 日志/HardState fsync；尾部撕裂截断、中间损坏报错 |
| M3 | [Raft 核心](reports/M3-20261213-raft-core.md) | 2026-12-13 | 三节点选主/复制/failover/落后补齐/重启重放全通过 |
| M3 | [Raft-backed KV](reports/M3-20261213-raftkv.md) | 2026-12-13 | Put 复制到三节点；follower 拒绝写；failover 后旧值不丢 |
| M3 | [线性读屏障](reports/M3-20261213-linearizable-read.md) | 2026-12-13 | leader noop 屏障读；follower 返回 ErrNotLeader |
| M3 | [TCP transport](reports/M3-20261213-tcp-transport.md) | 2026-12-13 | 三节点真实 TCP 选主并复制 Put；并发写帧无交错 |
| M3 | [Raft RESP](reports/M3-20261213-raft-resp.md) | 2026-12-13 | 三进程 RESP 集群 leader 写、三节点读通过 |
| M3 | [Raft TTL/CAS](reports/M3-20261213-raft-ttl-cas.md) | 2026-12-13 | TTL/EXPIRE/CAS 进入 Raft 编码；三进程 CAS/TTL 通过 |
| M3 | [Raft 快照](reports/M3-20261213-raft-snapshot.md) | 2026-12-13 | 快照压缩/重启/损坏检测；落后 follower 通过 InstallSnapshot 补齐 |
| M3 | [kill -9 leader](reports/M3-20261213-raft-failover.md) | 2026-12-13 | leader 崩溃后重选、继续写；旧 leader 重启追平 |
| M3 | [自动快照](reports/M3-20261213-auto-snapshot.md) | 2026-12-13 | applied 每增长 N 条自动快照并压缩日志 |
| M3 | [单步成员变更](reports/M3-20261213-raft-membership.md) | 2026-12-13 | 配置持久化；加/删节点；明确无 joint consensus 的安全限制 |
