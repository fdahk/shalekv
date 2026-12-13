# M2 block 编码缓冲复用报告（2026-12-13）

> 本轮改 KV 写/compaction 路径：`tableWriter` 为每个输出 block 复用同一块编码缓冲，避免 append 反复扩容。
> 环境见 [`env.txt`](M2-20261213-block-encode-reuse/env.txt)，原始 benchmark 见 [`benchmark.txt`](M2-20261213-block-encode-reuse/benchmark.txt)，复跑见 [`commands.sh`](M2-20261213-block-encode-reuse/commands.sh)。

## 1. 结论

每个 32-entry、100B value 的 block 编码：

| 指标 | alloc | reuse | 变化 |
|---|---:|---:|---:|
| 分配次数 | 10 allocs/op | **0 allocs/op** | 消除 |
| 分配字节 | 12,448 B/op | **0 B/op** | 消除 |
| 延迟 | 1,210–1,240 ns/op | **172–173 ns/op** | **约 7.1×** |

**一句话**：`encodeBlock` 从 nil 开始 append，4KB 左右 block 会产生约 10 次扩容；复用 writer 级缓冲后单 block 编码零分配，微基准延迟从约 1.2µs 降到约 173ns。

## 2. 代码改动

- `encodeBlockTo(dst, entries)`：把 entries 编码到可复用缓冲；`encodeBlock` 保留一次性分配版本；
- `tableWriter` 新增 `blockBuf`：
  - 创建 writer 时按 `Options.BlockSize` 预分配；
  - `flushBlock` 用 `encodeBlockTo(w.blockBuf[:0], w.cur)`，编码后 `writeBlock` 同步写，返回即可复用；
- flush 与 compaction 都走 `tableWriter`，因此两条路径都受益。

### 安全性

`writeBlock` 先写 header 再写 data，二者都是同步写；`bufio.Writer.Write` 会把数据拷进自己的缓冲或直接同步写底层文件。`writeBlock` 返回后，`blockBuf` 可以安全覆盖。

## 3. 结果

```text
BenchmarkEncodeBlockAlloc-18   965170   1240 ns/op  12448 B/op  10 allocs/op
BenchmarkEncodeBlockAlloc-18  1000000   1210 ns/op  12448 B/op  10 allocs/op
BenchmarkEncodeBlockAlloc-18   978692   1223 ns/op  12448 B/op  10 allocs/op

BenchmarkEncodeBlockReuse-18  6935145    172.5 ns/op      0 B/op   0 allocs/op
BenchmarkEncodeBlockReuse-18  6926229    172.0 ns/op      0 B/op   0 allocs/op
BenchmarkEncodeBlockReuse-18  6935062    172.8 ns/op      0 B/op   0 allocs/op
```

## 4. 分析

1. **主要收益来自消除 slice 扩容**：`encodeBlock` 没有预分配，32 条 entry 需要多次 append 扩容，产生 10 次分配和大量拷贝。
2. **writer 级复用最自然**：block 编码天然串行于一个 `tableWriter`，不需要 `sync.Pool`；`blockBuf` 生命周期与 writer 一致，简单且无并发共享。
3. **预分配减少首块开销**：`newTableWriter` 按 `BlockSize` 预分配，首个 block 也不用从 0 扩容。
4. **微基准不等于端到端**：实际 flush/compaction 还有 memtable 迭代、SST 写入、manifest、文件系统开销；本报告只证明 block 编码本身的分配与 CPU 成本下降。

## 5. 测试

- `TestEncodeBlockToReuse`：带旧数据缓冲、容量不足扩容，结果与 `encodeBlock` 一致；
- 既有 block decode / group commit / CASBatch / LSM 全量测试通过。

## 6. 局限性与下一步

- 微基准只覆盖 32 entries、100B value；大 value/小 block 的扩容行为不同；
- 端到端 flush/compaction 吞吐未单独跑，下一步可做 compaction 专项 benchmark；
- 迭代器路径的 `decodeBlock` 仍可能扩容，可做容量估算或用独立缓冲；
- 下一步 KV 内核：compaction 端到端基准、迭代器解码预分配、并发读扩展性。
