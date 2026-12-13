# M2 点查 block 解码缓冲复用报告（2026-12-13）

> 本轮只改 KV 读路径：点查 `table.get` 解码 block 时复用 `[]kvEntry` 缓冲，避免 append 反复扩容。
> 环境见 [`env.txt`](M2-20261213-block-decode-pool/env.txt)，原始 benchmark 输出见同目录，复跑见 [`commands.sh`](M2-20261213-block-decode-pool/commands.sh)。

## 1. 结论

| 指标 | before | after | 变化 |
|---|---:|---:|---:|
| 分配次数 | 6 allocs/op | **1 alloc/op** | **-83%** |
| 分配字节 | 3,517 B/op | **112 B/op** | **-96.8%** |
| 延迟 | 735–745 ns/op | **266–272 ns/op** | **约 -63%** |

**一句话**：点查 block 解码原来用 `var entries []kvEntry` 反复 append，4KiB block 会产生 5 次扩容；复用预分配缓冲后只剩一次 value 拷贝分配，延迟从约 740ns 降到约 270ns。

## 2. 代码改动

- `decodeBlockTo(dst, data)`：把 block 解码到可复用切片；容量不足时自动扩容；
- `decodeBlock` 保留一次性分配版本，供迭代器路径使用；
- `blockEntriesPool`：点查路径复用 `[]kvEntry`：
  - 预分配 cap 64，覆盖 4KiB block 的典型条目数；
  - 只回收 `cap <= 2048` 的切片，避免大 block 长期占用内存；
  - entries 里的 key/value 仍然指向 block 数据，不拷贝。

### 为什么迭代器不能复用

`tableIterator` 会把当前 block 的 `entries` 保存在迭代器里，直到移动到下一个 block；如果复用同一块缓冲，换块时旧 entries 会被覆盖。只有 `table.get` 是“解码后立即用完”，可以安全回池。

## 3. 结果

```text
before:
BenchmarkGetPointAllocs-18  1649257  736.1 ns/op  3517 B/op  6 allocs/op
BenchmarkGetPointAllocs-18  1639363  734.9 ns/op  3517 B/op  6 allocs/op
BenchmarkGetPointAllocs-18  1668219  745.1 ns/op  3517 B/op  6 allocs/op

after:
BenchmarkGetPointAllocs-18  4350004  271.7 ns/op   112 B/op  1 allocs/op
BenchmarkGetPointAllocs-18  4257696  266.0 ns/op   112 B/op  1 allocs/op
BenchmarkGetPointAllocs-18  4467931  270.7 ns/op   112 B/op  1 allocs/op
```

原始输出：

- [`benchmark-before.txt`](M2-20261213-block-decode-pool/benchmark-before.txt)
- [`benchmark-after.txt`](M2-20261213-block-decode-pool/benchmark-after.txt)

## 4. 分析

1. **主要收益来自消除 slice 扩容**：`decodeBlock` 原实现没有预分配，4KiB block（约 30+ 条 entry）会按 1→2→4→8→16→32 扩容，产生 5 次额外分配和大量拷贝。
2. **剩余 112B 是 value 拷贝**：`decodeRecord` 会 `cloneBytes` 返回值给调用方，这个分配不能省，否则调用方可能持有 block cache 的内部数据。
3. **延迟下降与分配下降一致**：从约 740ns 到约 270ns，主要是减少 allocator/GC 与 slice 扩容拷贝，而不是 block 读取路径变化。
4. **block cache 命中场景**：本 benchmark 数据量 10k×100B 约 1MB，8MiB cache 基本全命中，因此测的是纯解码/返回拷贝路径；冷读场景还要叠加磁盘 I/O。

## 5. 测试

- `TestDecodeBlockToReuse`：复用带旧数据缓冲、连续复用、容量不足扩容，结果与 `decodeBlock` 一致；
- 既有 group commit / CASBatch / LSM 全量测试通过。

## 6. 局限性与下一步

- 单机、热 cache、10k key、100B value、4KiB block；冷读/大 value 需另测；
- 迭代器路径仍使用 `decodeBlock`，未做容量预分配；可以在 `decodeBlock` 里按 data 长度估算初始 cap，减少迭代器扩容；
- 剩余 1 次分配是 value 拷贝，若未来引入引用计数/零拷贝 API 才能进一步降低，但会改变调用方生命周期契约；
- 下一步：迭代器解码预分配、并发读扩展性、table 生命周期引用计数。
