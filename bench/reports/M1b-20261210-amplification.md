# M1b 放大与停顿报告（2026-12-10）

> 本报告直接调用引擎 API，不经过 RESP；目的是验证 M1b 的读/写放大与维护停顿可测量、可解释。
> 环境见 [`env.txt`](M1b-20261210-amplification/env.txt)，原始数据见 [`stats.json`](M1b-20261210-amplification/stats.json)，复跑见 [`commands.sh`](M1b-20261210-amplification/commands.sh)。

## 1. 结论

| 指标 | 结果 | 口径 |
|---|---:|---|
| 写放大 | **4.53** | (WAL 字节 + SST 写出字节) / 用户逻辑字节 |
| 读放大（本报告口径） | **5.02** | (SST 探测数 + block 读数) / 用户点查数 |
| 纯 block 读放大 | **1.022** | block 读数 / 用户点查数 |
| Bloom 否定率 | **74.45%** | BloomNegatives / BloomChecks |
| Flushes / Compactions | 11 / 2 | 10 万 key、16B value、1MiB memtable |
| flush 累计耗时 | 144.26ms | 11 次 flush 合计 |
| compaction 累计耗时 | 41.50ms | 2 次 compaction 合计 |
| 单次最大维护停顿 | 21.25ms | flush/compaction 单次墙钟最大值 |
| 写 stall | 0 次 | 单线程顺序写，flush 未形成积压 |

**结论**：在本轮小数据集下，写放大 4.53、读放大 5.02，均低于 M1b 的 ≤10 目标；但读放大主要由 **SST 探测**贡献，真实 block 读只有 1.022 次/查询，Bloom 过滤掉了约 74% 的探测。单次维护停顿达到 21ms，足以解释 RESP 基线里写 P999 的毫秒级尾部；下一步应优先做 group commit 与并发写 stall 观测。

## 2. 环境

| 项 | 值 |
|---|---|
| 机器 | Apple M5 Pro，18 核 |
| 内存 | 48 GiB |
| OS | macOS 26.4（Darwin arm64） |
| 磁盘 | APFS，Apple Fabric，SSD |
| Go | go1.26.5 darwin/arm64 |
| 提交 | `43d6b1c` + 未提交的 M1a/M1b 改动 |
| 引擎配置 | memtable 1MiB，block cache 8MiB，sync=never |
| 数据量 | 100,000 key × (12B key + 16B value) = 2.8MB 逻辑字节 |
| 收尾操作 | `Flush()` + `Compact()` |

## 3. 方法

```mermaid
flowchart LR
    W["顺序写 10 万 key<br/>value=16B"] --> F["Flush<br/>memtable→L0"]
    F --> C["Compact<br/>L0→L1"]
    C --> R["顺序点查 1000 次"]
    R --> S["读取 Stats<br/>计算放大与停顿"]
```

- 用 `bench/amplification` 直接调用 `storage.Engine`，避免 CLI/REPL 与 RESP 开销；
- 每次运行使用全新临时目录，计数器从 0 开始；
- memtable 调成 1MiB，是为了在 2.8MB 数据量下触发 11 次 flush 和 2 次 compaction；默认 4MiB 可能只 flush 一两次，放大数据没有代表性；
- 读阶段只读前 1000 个 key，保证全部命中，不会把 miss 的 Bloom 否定混进“存在 key”的读放大；
- 统计是进程内累计值，重启后归零；本报告是一次运行的绝对值。

## 4. 指标定义

| 指标 | 定义 | 说明 |
|---|---|---|
| `LogicalWriteBytes` | 用户 key+value 字节 | delete 只计 key，TTL 元数据不计 |
| `WALBytes` | WAL payload + 8B record header | 不含 manifest 写入 |
| `SSTWriteBytes` | flush/compaction 输出 SST 文件逻辑大小 | 包含 block/index/Bloom/footer |
| `WriteAmp` | (WALBytes + SSTWriteBytes) / LogicalWriteBytes | ≥1 才算正常 |
| `GetCalls` | 用户 `Get`/`Snapshot.Get` 次数 | 不含 CAS/EXPIRE/DEL 的内部检查 |
| `SSTProbes` | 点查检查过的 SSTable 数 | 包含被 Bloom 否定的表 |
| `SSTReads` | Bloom 通过、进入索引/块读取的 SSTable 数 | 与 `SSTProbes` 的差值就是 Bloom 省下的表 |
| `BlockReads` | 点查访问的 block 次数 | 包含 block cache 命中，不区分磁盘/内存 |
| `ReadAmp` | (SSTProbes + BlockReads) / GetCalls | 本报告口径，偏保守；纯 block 口径见结论表 |
| `FlushNanos` / `CompactionNanos` | 维护操作累计墙钟耗时 | 包含 SST 写入 + manifest 提交 |
| `MaxPauseNanos` | 单次 flush/compaction 最大墙钟耗时 | 不是所有并发维护之和 |
| `StallCount` | 写线程等待 immutable flush 的次数 | 等待发生在 writeMu 内，会阻塞并发写 |

> 设计取舍：`ReadAmp` 把“表探测”和“块读取”相加，是为了让 Bloom 的收益可见——如果只算 block 读，Bloom 调优前后的差别会被隐藏；但做磁盘 I/O 评估时必须同时看 `BlockReads` 与 `CacheMisses`，不能只拿 5.02 当磁盘放大。

## 5. 结果

| 指标 | 值 |
|---|---:|
| `GetCalls` | 1,000 |
| `SSTProbes` | 4,000 |
| `SSTReads` | 1,022 |
| `BlockReads` | 1,022 |
| `BloomChecks` | 4,000 |
| `BloomNegatives` | 2,978 |
| `ReadAmp` | 5.022 |
| `BlockReads/GetCalls` | 1.022 |
| `LogicalWriteBytes` | 2,800,000 |
| `WALBytes` | 5,700,000 |
| `SSTWriteBytes` | 6,988,871 |
| `WriteAmp` | 4.532 |
| `Flushes` | 11 |
| `Compactions` | 2 |
| `FlushNanos` | 144,263,292（144.26ms） |
| `CompactionNanos` | 41,498,291（41.50ms） |
| `MaxPauseNanos` | 21,249,458（21.25ms） |
| `StallCount` / `StallNanos` | 0 / 0 |
| 写阶段耗时 | 484.25ms |
| 读阶段耗时 | 2.24ms（1000 次点查） |

## 6. 观察与解释

1. **WAL 写放大 ≈2.04×**：每条 put 的逻辑字节是 12B key + 16B value = 28B；WAL 里还要写 batch header、op header、kind 等，实际约 57B/条，所以 WAL 字节是逻辑字节的 2 倍左右。这个开销是记录格式的固定成本，压缩/批量编码可以降低。
2. **SST 写放大 ≈2.50×**：flush 与 compaction 都会重写数据，输出文件还包含 index、Bloom、footer。11 次 flush + 2 次 compaction 把 2.8MB 逻辑数据写成 6.99MB SST，符合“写放大 = WAL + 多次重写”的预期。
3. **总写放大 4.53，低于 ≤10 目标**：当前是顺序写、无覆盖、无删除的偏乐观场景；随机覆盖写会保留多版本、触发更多 compaction，写放大会更高，需在下一轮用随机负载复测。
4. **读放大 5.02，但真实 block 读只有 1.022 次/查询**：每次查询平均探测 4 个 SSTable，其中约 3 个被 Bloom 否定，只有约 1 个进入 block 读取。Bloom 否定率 74.45% 是读路径最重要的优化点；继续调 `BloomBitsPerKey` 可以换取更低探测率，但会增加内存与 SST 大小。
5. **最大维护停顿 21.25ms**：flush 累计 144ms、compaction 累计 41.5ms，单次最大 21ms。RESP 基线的写 P999 是 3–4.5ms、读 P999 0.3–0.5ms，说明后台维护与前台请求的争用已经能在尾部观测到；但目前没有把 pause 与具体请求对齐，下一步要在 RESP 层记录“请求等待维护”的时间。
6. **写 stall 为 0**：本轮单线程顺序写，memtable 满后主动 `Flush()` 等待，后台 flush 没有积压；并发写或更大 value 下 stall 才会出现，不能据此认为引擎没有写停顿风险。

## 7. 局限性（诚实声明）

- 顺序写、无覆盖、无删除，写放大偏乐观；随机覆盖/删除会触发更多版本与 compaction；
- 单线程、无 fsync，不代表并发与持久化模式；
- 数据集只有 2.8MB 逻辑字节，未达到稳态 compaction；更大数据集应单独实验；
- 只跑一次，没有 warmup 与重复实验；计数器是进程累计值；
- `SSTWriteBytes` 是逻辑文件大小，不是 SSD 实际写入字节；真实写放大需要 iostat/磁盘计数器；
- `ReadAmp` 是保守口径（表探测+块读），不能直接当磁盘读放大；磁盘读放大应结合 `CacheMisses` 与 block 大小；
- `MaxPauseNanos` 是单次维护操作墙钟，不是端到端请求延迟。

## 8. 复跑

```bash
go run ./bench/amplification \
  -keys 100000 -value-size 16 -gets 1000 \
  -memtable-mb 1 -flush -compact -json
```

或直接执行 [`commands.sh`](M1b-20261210-amplification/commands.sh)。

## 9. 下一步

1. **group commit**：当前 `SyncAlways` 在 writeMu 内逐条 fsync，是写吞吐数量级瓶颈；
2. 并发写实验：记录 `StallCount/StallNanos` 与请求 P99/P999 的对应关系；
3. 随机覆盖/删除负载，复测稳态写放大与空间放大；
4. Bloom bits、block size、target file size 的单一变量实验；
5. 把 `Stats` 通过 RESP `INFO` 暴露，便于压测时在线观测。
