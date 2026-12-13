# M2 CASBatch 与 group commit window 报告（2026-12-13）

> 本轮只改 KV 内核：新增 `CASBatch` 原子条件批写，以及可选的 group commit 等待窗口。
> 环境见 [`env.txt`](M2-20261213-cas-batch-group-window/env.txt)，原始数据见同目录 JSON，复跑见 [`commands.sh`](M2-20261213-cas-batch-group-window/commands.sh)。

## 1. 结论

| 项 | 结果 |
|---|---|
| `CASBatch` 原子性 | 条件写与 extra 多 key 操作同一条 WAL batch；不匹配时零写入；崩溃恢复不出现半条 batch |
| `CASBatch` 并发 | 32 并发争同一条件，只有一个赢家，只有赢家的 extra key 可见 |
| `GroupCommitWindow=0` | 2,228 ops/s，P50 6.79ms，P99 12.04ms |
| `GroupCommitWindow=500µs` | **3,827 ops/s，P50 4.02ms，P99 7.24ms** |
| `GroupCommitWindow=2ms` | 2,645 ops/s，P50 6.01ms，P99 7.21ms |
| 500µs 相对 0 | 吞吐 **1.72×**，P50 **1.69× 降低** |

**一句话**：`CASBatch` 把“条件写 + 多 key 更新”收敛成一条原子 WAL batch；500µs 的 group commit 窗口能把 16 并发 SyncAlways 吞吐再提升 72%，但窗口过长（2ms）会因为每个 batch 都多等一个固定窗口而拖慢。

## 2. 代码改动

### 2.1 `CASBatch`

```go
CASBatch(key, expected, value []byte, extra *Batch) (bool, error)
```

```mermaid
flowchart LR
    C["CASBatch(key, expected)"] --> R["writeMu 内读取当前值"]
    R -->|不匹配| N["返回 false，零写入"]
    R -->|匹配| B["合并 key 新值 + extra.ops"]
    B --> W["一条 WAL batch"]
    W --> M["memtable 连续序列号"]
    W --> S["释放锁后 group commit fsync"]
```

- 条件判断、key 新值、extra 操作只生成一条 WAL 记录；
- 崩溃恢复时整条 batch 要么重放、要么被截断，不会出现“key 改了、extra 没写”；
- 约束：`expected=nil` 表示 key 必须不存在；`value=nil` 表示删除 key；`extra` 不应重复写 key。

### 2.2 `GroupCommitWindow`

`Options.GroupCommitWindow` / CLI `-sync-window`：

- leader 成为 syncer 后先等待窗口，再快照 WAL `size` 并 fsync；
- 窗口内其他写可以继续 append，并进入本轮 target；
- 默认 0，不改变单写延迟；窗口越大，batch 越大但单次写等待越久。

```mermaid
flowchart TD
    L["leader 成为 syncer"] --> W["等待 window"]
    W --> A["其他写继续 append"]
    W --> T["快照 size 作为 target"]
    T --> F["一次 fsync"]
    F --> P["synced=target 并广播"]
```

## 3. 测试

新增/更新测试：

- `TestCASBatchAtomic`：匹配写入、不匹配零写入、expected=nil 创建、崩溃恢复后两 key 同时存在；
- `TestCASBatchConcurrent`：32 并发仅一个赢家，只有赢家的结果 key 存在；
- `TestGroupCommitWindow`：窗口模式下并发写仍保证每个 Put 返回前 offset 被 synced 覆盖，Close 后重开数据完整；
- 既有 `TestCloseWithSnapshot` 等全量测试保持通过。

执行：

```bash
go build ./...
go vet ./...
go test ./...
go test -race ./internal/storage/lsm -run 'TestGroupCommit|TestCASBatch'
```

结果：全部通过。

## 4. 窗口对比数据

| 窗口 | ops | ops/s | P50 | P99 | P999 | error |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 6,685 | 2,228 | 6.79ms | 12.04ms | 15.92ms | 0 |
| 500µs | 11,483 | 3,827 | 4.02ms | 7.24ms | 10.05ms | 0 |
| 2ms | 7,936 | 2,645 | 6.01ms | 7.21ms | 8.27ms | 0 |

原始数据：

- [`window-0.json`](M2-20261213-cas-batch-group-window/window-0.json)
- [`window-500us.json`](M2-20261213-cas-batch-group-window/window-500us.json)
- [`window-2ms.json`](M2-20261213-cas-batch-group-window/window-2ms.json)

## 5. 分析

1. **500µs 同时改善吞吐和 P50**：窗口让更多并发写进入同一轮 fsync，减少 fsync 次数与 writeMu 外排队；窗口本身只有 0.5ms，小于节省的排队时间。
2. **2ms 反而变慢**：每个 leader 都固定多等 2ms，而 16 个连接每轮最多贡献约 16 条新写；当窗口长于“收满一批”的时间，吞吐由窗口长度而不是 fsync 决定。
3. **P99 在 2ms 下略低**：更长的窗口让每批更稳定，减少批次数，但代价是 P50 和吞吐；这不是免费的优化。
4. **窗口需要按机器/并发调优**：本机 500µs 较优，不代表其他机器；后续可以做自适应窗口（根据上一轮 batch 大小调整）。
5. **CASBatch 不影响 Put 热路径**：本轮窗口数据使用普通 Put，CASBatch 只增加条件检查路径；两者独立。

## 6. 局限性与下一步

- 单机 loopback、16B value、3s、单次运行、无 warmup；
- 窗口只测了 0/500µs/2ms 三点，未扫全参数；
- 没有统计实际 fsync 次数/batch 大小，无法直接画出“窗口-批大小”曲线；
- 下一步 KV 内核任务：table 生命周期引用计数（修复 Close 与并发读/快照的契约）、对象池/GC、窗口自适应、并发读扩展性。
