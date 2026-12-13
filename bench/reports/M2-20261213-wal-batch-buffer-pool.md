# M2 WAL batch 缓冲复用报告（2026-12-13）

> 本轮只改 KV 写路径：复用 WAL batch 编码缓冲，降低每次 Put 的堆分配。
> 环境见 [`env.txt`](M2-20261213-wal-batch-buffer-pool/env.txt)，原始 benchmark 输出见同目录，复跑见 [`commands.sh`](M2-20261213-wal-batch-buffer-pool/commands.sh)。

## 1. 结论

| 指标 | before | after | 变化 |
|---|---:|---:|---:|
| 分配字节 | 1,183–1,185 B/op | 1,034–1,042 B/op | **约 -12.5%** |
| 分配次数 | 11 allocs/op | 10 allocs/op | **-1 次/写** |
| 延迟 | 2.90–3.10µs/op | 2.91–3.43µs/op | 噪声范围内 |

**一句话**：每次写少一次编码缓冲分配、少约 150B 垃圾；延迟没有明显变化，收益主要体现在 GC 压力与分配次数，而不是单次 CPU 时间。

## 2. 代码改动

- `encodeBatchTo(dst, baseSeq, ops)`：把 batch 编码进可复用缓冲；容量不足时自动扩容；
- `encodeBatch` 保留为一次性分配版本，供测试/其他调用；
- `batchBufferPool` 使用 `sync.Pool` 复用缓冲：
  - 只回收 `cap <= 1MiB` 的缓冲，避免大 batch 长期占内存；
  - `writeLocked` 在 `wal.append` 返回后立即回池。
- **坑点**：只有 WAL append 是同步写，payload 返回后才能复用；如果以后 WAL 改成异步队列，payload 可能仍被后台引用，必须改成拷贝或引用计数。

## 3. 为什么只池化 payload

- `Batch`、key/value 克隆、internal key、memtable 节点不能安全池化：
  - memtable/skiplist 可能长期持有这些切片；
  - 复用会导致已写入的数据被覆盖。
- payload 只在 `wal.append` 期间被使用，append 同步完成后即可回收，是写路径里最安全的一块大分配。

## 4. 结果

```text
before:
BenchmarkPutPayloadAllocs-18  353677  3096 ns/op  1185 B/op  11 allocs/op
BenchmarkPutPayloadAllocs-18  375057  2962 ns/op  1185 B/op  11 allocs/op
BenchmarkPutPayloadAllocs-18  397850  2900 ns/op  1183 B/op  11 allocs/op

after:
BenchmarkPutPayloadAllocs-18  339727  3427 ns/op  1034 B/op  10 allocs/op
BenchmarkPutPayloadAllocs-18  336776  3116 ns/op  1034 B/op  10 allocs/op
BenchmarkPutPayloadAllocs-18  369811  2914 ns/op  1042 B/op  10 allocs/op
```

原始输出：

- [`benchmark-before.txt`](M2-20261213-wal-batch-buffer-pool/benchmark-before.txt)
- [`benchmark-after.txt`](M2-20261213-wal-batch-buffer-pool/benchmark-after.txt)

## 5. 测试

- `TestEncodeBatchToReuse`：复用带旧数据的缓冲、连续复用、容量不足扩容，结果都与 `encodeBatch` 一致；
- 既有 CASBatch / group commit / LSM 全量测试通过；
- benchmark 使用 1GiB memtable，避免 flush/compaction 分配污染。

## 6. 局限性与下一步

- `sync.Pool` 会被 GC 清理，GC 压力大时复用率会下降；
- 延迟差异在噪声内，不能宣称 CPU 时间下降；
- 剩余 10 次分配仍在 Batch、key/value 克隆、internal key、memtable 节点上，这些对象生命周期与数据结构绑定，不能直接池化；
- 下一步可做：读路径 block 解码缓冲复用、table 生命周期引用计数（需要独立设计）、并发读扩展性。
