# M2 group commit 对比报告（2026-12-13）

> 对比 group commit 前后 `SyncAlways` 写吞吐与延迟。old 为提交 `c67428b`，new 为当前工作区改动；同一台机器、同一负载、同一份 loadgen。
> 环境见 [`env.txt`](M2-20261213-group-commit/env.txt)，原始数据见同目录 JSON，复跑见 [`commands.sh`](M2-20261213-group-commit/commands.sh)。

## 1. 结论

| 指标 | old（16 连接） | new（1 连接） | new（16 连接） | 提升 |
|---|---:|---:|---:|---:|
| 写吞吐 | 310 ops/s | 280 ops/s | **2,228 ops/s** | **7.18×** |
| 写 P50 | 49.05ms | 3.83ms | **6.79ms** | **7.22× 降低** |
| 写 P99 | 71.89ms | 6.00ms | **12.04ms** | **5.97× 降低** |
| 写 P999 | 75.07ms | 8.21ms | **15.92ms** | 4.72× 降低 |
| error | 0 | 0 | 0 | — |

**一句话**：group commit 把“持锁逐条 fsync”改成“追加后释放锁、共享一次 fsync”，16 并发下 SyncAlways 写吞吐提升 7.18×，P50 从 49ms 降到 6.8ms；单连接吞吐基本不变，符合预期。

## 2. 环境

| 项 | 值 |
|---|---|
| 机器 | Apple M5 Pro，18 核 |
| 内存 | 48 GiB |
| OS | macOS 26.4（Darwin arm64） |
| 磁盘 | APFS，Apple Fabric，SSD |
| Go | go1.26.5 darwin/arm64 |
| old | commit `c67428b` |
| new | 工作区未提交的 group commit 改动 |
| 服务端 | `-sync always`，memtable 4MiB，block cache 8MiB |
| 负载 | 16 连接（另测 1 连接），10,000 key，16B value，3s，只写，uniform |
| 运行次数 | 每组 1 次，无 warmup |

## 3. 改动前后

### 3.1 old：writeMu 内逐条 fsync

```mermaid
flowchart LR
    W["写请求"] --> L["持有 writeMu"]
    L --> A["追加 WAL + 写 memtable"]
    A --> F["fsync"]
    F --> R["返回并释放锁"]
```

16 个连接在 `writeMu` 上排队；P50 49ms 主要是**排队时间**，不是单次 fsync（new 单连接测得裸 fsync P50 约 3.8ms）。

### 3.2 new：append 与 fsync 拆开

```mermaid
flowchart LR
    W["并发写"] --> L["writeMu: 追加 WAL + memtable"]
    L --> T["返回 ticket(wal, offset)，释放 writeMu"]
    T --> G{"已有 sync leader?"}
    G -- 是 --> Q["等待 syncCond"]
    G -- 否 --> F["成为 leader：快照 size → fsync"]
    F --> B["推进 synced 并广播"]
    Q --> B
```

- 写线程在 `writeMu` 内只做 WAL 追加与 memtable 更新，返回 `(wal, offset)` ticket；
- 释放 `writeMu` 后调用 `syncTo(offset)`：若 `synced >= offset` 直接返回，否则等待或成为 leader；
- leader 快照当前 WAL `size` 作为 target，一次 fsync 覆盖所有已追加记录，然后推进 `synced` 并广播；
- fsync 期间其他写仍可追加，它们会被并入下一轮；
- ticket 持有 WAL 指针而不是重新读 `db.wal`，因为等待期间可能发生轮转；旧 WAL 的 `rotateLocked` 会先 `sync` 再 `close`，保证 pending ticket 的 offset 已被覆盖。

## 4. 结果

| 组 | ops | ops/s | P50 | P99 | P999 | error |
|---|---:|---:|---:|---:|---:|---:|
| old / 16 conn | 932 | 310 | 49.05ms | 71.89ms | 75.07ms | 0 |
| new / 1 conn | 839 | 280 | 3.83ms | 6.00ms | 8.21ms | 0 |
| new / 16 conn | 6,685 | 2,228 | 6.79ms | 12.04ms | 15.92ms | 0 |

原始数据：

- [`old-16conn.json`](M2-20261213-group-commit/old-16conn.json)
- [`new-1conn.json`](M2-20261213-group-commit/new-1conn.json)
- [`new-16conn.json`](M2-20261213-group-commit/new-16conn.json)

## 5. 分析

1. **old 的 49ms P50 是锁排队**：new 单连接 P50 3.83ms 接近裸 fsync 延迟；old 16 连接把单次 fsync 串行化，每个请求平均排队等待约 49ms。
2. **group commit 收益来自并发**：new 单连接 280 ops/s 与 old 16 连接 310 ops/s 接近；new 16 连接提升到 2,228 ops/s，说明多个写被合并进了同一轮 fsync。
3. **为什么不是 16×**：loadgen 每个连接同一时刻只有一条 in-flight 写，拿到响应才发下一条；一轮 fsync 期间每个连接最多贡献一条新写，batch 上限受连接数限制。换成 pipeline/async 客户端后 batch 会更大。
4. **P999 仍有 15.9ms**：group commit 降低的是“排队 + 逐条 fsync”，但单次 fsync、WAL 轮转、memtable flush 仍可能让某个请求等更久；后续需要把 stall/pause 与请求延迟对齐。
5. **单连接不变**：没有并发就没有 batch，group commit 只降低锁排队，不降低单次 fsync 成本；这与设计目标一致。

## 6. 正确性处理

本轮同时补了以下边界测试与注释：

- `TestGroupCommitSyncAlwaysConcurrent`：8 goroutine × 50 写，memtable 8KiB 强制 WAL 轮转；Close 后重开验证全部数据。
- `TestWALGroupSyncWaiter`：16 个等待者共享 fsync；已 synced 的 offset 在 WAL 关闭后仍返回成功；未覆盖 offset 在关闭后返回 `ErrClosed`。
- `syncErr` 是粘性的：一次 fsync 失败后，后续 `syncTo` 直接返回错误；`waitWrite` 同时设置 `db.bgErr`，让后续写快速失败。
- `close` 先等待正在进行的 fsync，再标记 closed 并关文件，避免对已关闭/复用的 fd 做 fsync。
- `append` 的部分写失败会把 DB 标记为后台错误，避免后续记录接在半条记录后面。
- 语义说明：memtable 更新发生在 fsync 之前，因此并发读者可能看到“尚未返回给客户端”的写；单机 KV 可接受，Raft 模式下由 apply 顺序保证。

## 7. 崩溃恢复

`SYNC=always` 下执行 [`scripts/crash-test.sh`](../../scripts/crash-test.sh)：

```bash
KEYS=200 SYNC=always ./scripts/crash-test.sh
```

结果：`200/200` 已确认写入在 `kill -9` 后全部恢复，说明 group commit 没有破坏“返回即持久”的承诺。

## 8. 局限性

- 单机 loopback、16B 小 value、3s、单次运行、无 warmup；
- 结果依赖本机 APFS fsync 延迟与连接数，换机器/换并发需要重测；
- loadgen 每连接只有一条 in-flight 写，batch 大小受连接数限制；
- 只优化了 `SyncAlways`；`SyncInterval`/`SyncNever` 行为未变；
- 没有统计实际 fsync 次数/batch 大小，也没有把 fsync 延迟与请求 P99 精确对齐；
- 未做 group commit 等待窗口调优；加窗口可能提高 batch，但会增加单写延迟。

## 9. 下一步

1. 给 loadgen 增加 pipeline/async 模式，测更大 batch；
2. 统计 `syncTo` 调用数 / 实际 fsync 次数，量化 batch 大小；
3. 把 `StallCount/StallNanos` 与请求 P99/P999 对齐；
4. fsync 策略三组对比（always / interval / never）；
5. M2 其余部分：对象池、GC 实验、并发读扩展性。
