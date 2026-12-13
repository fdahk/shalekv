# M2 group commit 统计报告（2026-12-13）

> 本轮只加 KV 内核可观测性：在 `Stats` 中暴露 group commit 的 sync 请求数与实际 fsync 批次数，用数据验证 batching 是否真的发生。
> 环境见 [`env.txt`](M2-20261213-group-commit-stats/env.txt)，原始测试输出见 [`test.log`](M2-20261213-group-commit-stats/test.log)，复跑见 [`commands.sh`](M2-20261213-group-commit-stats/commands.sh)。

## 1. 结论

8 goroutine × 50 次 Put（共 400 次写）在 `sync=always` 下：

| 窗口 | sync 请求 | fsync 批次 | 平均 batch |
|---|---:|---:|---:|
| 0 | 400 | 91 | 4.40 |
| 500µs | 400 | 50 | 8.00 |

**一句话**：500µs 窗口把 fsync 次数从 91 降到 50（约 -45%），平均每批写从 4.40 提升到 8.00；这与上一轮窗口压测的吞吐提升方向一致，说明 group commit 不是“只在压测里偶然变快”，而是确实合并了 fsync。

## 2. 代码改动

- 新增 `walSyncStats`，由 DB 持有、所有 WAL 轮转共享：
  - `SyncRequests`：`syncTo` 调用次数（含已满足的快速返回、轮转/Close 的内部 sync）；
  - `FsyncBatches`：实际执行 `f.Sync()` 的次数；
  - `AvgSyncBatch = SyncRequests / FsyncBatches`。
- 计数放在 DB 级而不是单个 `wal` 上：WAL 轮转后如果只看新 WAL，会丢掉历史批次数据。
- `Stats` 新增 `SyncRequests`、`FsyncBatches`、`AvgSyncBatch`，沿用原子变量，不增加写路径锁。

### 口径说明

- `SyncRequests` 不等于“用户写次数”：轮转、Close、手动 `Sync()` 也会调用 `syncTo`；
- 如果调用时 `synced >= offset`，会快速返回，计入请求但不产生 fsync；
- `AvgSyncBatch` 是“请求/批次”的比值，不是精确的“每条 fsync 覆盖多少条用户写”，用于横向比较同一个 workload 的 batching 程度。

## 3. 测试

```bash
go test -race ./internal/storage/lsm -run 'TestGroupCommitStats' -count=1 -v
```

输出：

```text
window=0s:    sync_requests=400 fsync_batches=91 avg_batch=4.40
window=500µs: sync_requests=400 fsync_batches=50 avg_batch=8.00
```

测试只断言统计非零、`requests >= batches`、`avg >= 1`，不把“窗口一定更优”写死；具体性能由 benchmark/压测报告判断。

## 4. 分析

1. **batching 真实发生**：400 次写没有产生 400 次 fsync，窗口 0 时已经合并到 91 批（并发写自然形成小批次），500µs 窗口进一步合并到 50 批。
2. **窗口收益与 fsync 次数一致**：上一轮同一 16 连接压测中，500µs 窗口把吞吐从 2,228 提到 3,827 ops/s；这里同 workload 下 fsync 批次约减半，两个结果互相印证。
3. **平均 batch 受并发与调度影响**：8×50 的测试里平均 4.4/8.0；压测中连接更多、value 更大，batch 会不同，不能直接套用绝对值。
4. **统计本身有开销**：每次 `syncTo` 多个原子加，但相比 fsync 的毫秒级成本可以忽略；仍建议只在需要观测时读 `Stats`。

## 5. 局限性

- race 模式会放大调度开销，绝对批次数量只用于同环境对比；
- 单次运行，无 warmup；
- 8 goroutine × 50 写、memtable 1MiB，未触发 WAL 轮转；轮转/Close 的内部 sync 会计入请求但不改变结论；
- 没有把“用户写条数 / fsync 次数”直接暴露；`AvgSyncBatch` 是请求口径的近似值。

## 6. 下一步

- 可以把 `SyncRequests/FsyncBatches` 接到 RESP `INFO`/监控，但那是 API 层，暂不做；
- KV 内核下一步：读路径 block 解码缓冲复用、table 生命周期引用计数（独立设计）、并发读扩展性。
