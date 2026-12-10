# M1a 引擎对比报告：LSM vs bbolt vs Badger（2026-12-10）

> 本报告比较**嵌入式引擎 API**，不经过 RESP 网络层；目的是回答“自研 LSM 与成熟引擎在同机同负载下的差距”，而不是给最终产品下结论。
> 环境见 [`env.txt`](M1a-20261210-engine-compare/env.txt)，原始数据见 [`compare.json`](M1a-20261210-engine-compare/compare.json)，复跑见 [`commands.sh`](M1a-20261210-engine-compare/commands.sh)。

## 1. 结论

| 项 | 结果 |
|---|---|
| 写吞吐（不同步） | LSM 250,197 ops/s；Badger 195,387；bbolt 59,599 |
| 相对写吞吐 | LSM 是 Badger 的 1.28×，是 bbolt 的 4.20× |
| 读吞吐（不同步） | bbolt 1,753,455 ops/s；LSM 513,289；Badger 319,910 |
| 写 P50（不同步） | LSM 2µs；Badger 4µs；bbolt 14µs |
| 写吞吐（fsync 路径） | LSM 322 ops/s；bbolt 151 ops/s（两者均为 fsync，可横比） |
| 磁盘占用（不同步） | LSM 16.1MiB；Badger 24.7MiB；bbolt 25.0MiB |
| 预加载 10 万 key | LSM 359ms；Badger 496ms；bbolt 1,556ms |

**一句话**：在热数据、单线程、同负载下，自研 LSM 的写吞吐领先两个成熟引擎，bbolt 的 mmap 读路径最快；逐写 fsync 后 LSM/bbolt 都掉两个数量级。Badger 的 `SyncWrites` 走 msync，不能与 fsync 的吞吐直接横比。

## 2. 环境

| 项 | 值 |
|---|---|
| 机器 | Apple M5 Pro，18 核 |
| 内存 | 48 GiB |
| OS | macOS 26.4（Darwin arm64） |
| 磁盘 | APFS，Apple Fabric，SSD |
| Go | go1.26.5 darwin/arm64 |
| 提交 | `43d6b1c` + 未提交的 M1a 改动 |
| 自研引擎 | memtable 4MiB，block cache 8MiB，sync=never/always（fsync） |
| bbolt | v1.5.1，单写者 B+树，每 op 一个事务，NoSync/NoGrowSync=!sync |
| Badger | v4.9.6，memtable 4MiB，vlog 16MiB，value threshold 64KiB，conflicts off，compression none，SyncWrites=!sync（msync） |

`bench/compare` 是**独立 Go module**：核心 `shalekv` module 不引入任何第三方引擎，只有对比工具 import bbolt/Badger。

## 3. 方法

```mermaid
flowchart LR
    K["预生成 10 万 key<br/>value=100B"] --> P["预加载全部 key<br/>sync=off，不计时"]
    P --> W["测量写<br/>随机覆盖 10 万次"]
    W --> R["测量读<br/>随机点查 10 万次"]
    R --> C["关闭引擎<br/>统计吞吐/分位/磁盘"]
```

- 三个引擎使用同一份 key 集合、同一 value、同一随机种子；
- 写阶段：随机 key 覆盖写；读阶段：随机点查，所有 key 已预加载；
- 单 goroutine、嵌入式 API，排除网络与 RESP 编解码；
- 同步模式：
  - `sync=never`：LSM `SyncNever`；bbolt `NoSync=true`+`NoGrowSync=true`；Badger `SyncWrites=false`；
  - `sync=always`：LSM 每写 `fsync` WAL；bbolt 每次 `Update` 提交并 `fsync`；Badger `SyncWrites=true`（memtable WAL `msync`，**不是 fsync**）；
- 吞吐 = 测量阶段 ops / 墙钟时间；分位由每 op 延迟排序得到；
- 数据集逻辑大小约 10MB，可完全放入 page cache/memory，属于**热数据**场景。

## 4. 结果

### 4.1 不同步（吞吐优先）

| 引擎 | 阶段 | ops | ops/s | P50 | P99 | P999 | 磁盘 |
|---|---|---:|---:|---:|---:|---:|---:|
| LSM | write | 100,000 | 250,197 | 2µs | 7µs | 61µs | 16.1MiB |
| LSM | read | 100,000 | 513,289 | 1µs | 6µs | 32µs | — |
| Badger | write | 100,000 | 195,387 | 4µs | 13µs | 19µs | 24.7MiB |
| Badger | read | 100,000 | 319,910 | 2µs | 9µs | 15µs | — |
| bbolt | write | 100,000 | 59,599 | 14µs | 66µs | 112µs | 25.0MiB |
| bbolt | read | 100,000 | 1,753,455 | 0µs | 0µs | 3µs | — |

### 4.2 同步模式（持久化优先）

| 引擎 | 同步机制 | 阶段 | ops | ops/s | P50 | P99 | P999 |
|---|---|---|---:|---:|---:|---:|---:|
| LSM | fsync WAL | write | 3,000 | 322 | 3.01ms | 5.03ms | 7.39ms |
| LSM | — | read | 3,000 | 88,070 | 4µs | 168µs | 279µs |
| bbolt | fsync commit | write | 3,000 | 151 | 6.19ms | 9.00ms | 15.27ms |
| bbolt | — | read | 3,000 | 307,010 | 2µs | 11µs | 67µs |
| Badger | **msync** | write | 3,000 | 39,834 | 24µs | 35µs | 41µs |
| Badger | — | read | 3,000 | 412,529 | 2µs | 9µs | 13µs |

> **不可横比**：Badger 的 `SyncWrites` 同步的是 mmap 的 memtable WAL（`msync`），LSM/bbolt 是 `fsync`。表中 Badger 的 39,834 ops/s 不能解读为“持久化写比 LSM 快 124×”。

## 5. 观察与解释

1. **写路径：自研 LSM 领先**。LSM 的写是 WAL 顺序追加 + memtable 插入；Badger 需要走事务、版本与 value-log/memtable 逻辑；bbolt 每个 `Update` 都要改 B+树页并提交事务。本轮热数据下 LSM 写吞吐是 Badger 的 1.28×、bbolt 的 4.20×。
2. **读路径：bbolt 最快**。bbolt 用 mmap 直接读页，点查接近零拷贝；LSM 要检查 memtable/immutable/L0/更深层，还有 Bloom 判断与 value 拷贝；Badger 还要经过 LSM/事务层。热数据集放大了 bbolt 的 mmap 优势。
3. **fsync 是数量级问题**：LSM 250k → 322 ops/s，bbolt 59.6k → 151 ops/s。两者都受单次 fsync 支配；M2 的 group commit 是最高优先级优化。
4. **fsync 下 LSM 仍快 2.13×**：LSM 每次只 sync WAL（P50 3.01ms），bbolt 提交要改页并 sync 数据文件（P50 6.19ms）。这是同机制下的可横比结论。
5. **Badger 的 msync 不能当作 fsync 对比**：msync 只保证映射页写回，和 fsync 的文件级落盘语义不同；要比较持久化成本，需要单独设计断电/故障注入实验（M3）。
6. **磁盘占用**：LSM 16.1MiB 最低；Badger 24.7MiB（vlog 预分配/逻辑大小）；bbolt 25.0MiB（4KB 页填充与事务残留）。只适用于本数据集，不能外推。
7. **预加载**：bbolt 逐 key 事务 1,556ms，Badger 496ms，LSM 359ms；这是 API/事务粒度差异，不是稳态吞吐。
8. **bbolt 读 P50 显示 0µs**：实际亚微秒级，按整数微秒截断为 0，不是零成本。

## 6. 公平性与局限

- bbolt 是 **B+树对照组**；Badger 是 LSM 主对标；两者都只代表**单 op API**，批量事务/批量写会改变结果。
- Badger 关闭了冲突检测、只保留 1 个版本、关闭压缩、memtable 调到 4MiB；这些是为了与本项目配置可比，不是 Badger 的性能上限。
- 只测单 goroutine 嵌入式调用；RESP 服务层开销见 [RESP 基线报告](M1a-20261210-resp-baseline.md)。
- 数据集 10MB 全在内存/page cache，属于热数据；大于内存、冷读、持续 compaction 下结论可能不同。
- 只跑一轮，没有 warmup 与重复实验；分位存在抖动（sync 组只读 3,000 次，读分位波动更明显）。
- 磁盘统计是文件逻辑大小之和，Badger/bbolt 的预分配/页填充可能高估实际占用。
- 没有 Redis 协议对象对比，也没有并发扩展性数据。

## 7. 复跑

```bash
cd bench/compare
go run . -keys 100000 -ops 100000 -sync-ops 3000 -sync both \
  -dir /tmp/shalekv-compare-m1a -json
```

或直接执行 [`commands.sh`](M1a-20261210-engine-compare/commands.sh)。

## 8. 下一步

1. 增加 Redis（协议对象）到对比矩阵；补充并发梯度（1/8/32 goroutine）；
2. 对比批量写 API 与 group commit 前后的差异；
3. 用大于内存的数据集测冷读与 compaction 稳态；
4. 引擎内埋点：flush/compaction 暂停、读写/空间放大；
5. 设计真正的持久化语义实验（断电/故障注入），而不是用 msync/fsync 混比。
