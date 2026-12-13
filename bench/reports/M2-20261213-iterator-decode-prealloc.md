# M2 迭代器 decodeBlock 预分配报告（2026-12-13）

> 本轮改 KV 读路径的迭代器分支：`decodeBlock` 按 block 大小预估 entries 容量，减少全量扫描时的 slice 扩容。
> 环境见 [`env.txt`](M2-20261213-iterator-decode-prealloc/env.txt)，原始 benchmark 见同目录，复跑见 [`commands.sh`](M2-20261213-iterator-decode-prealloc/commands.sh)。

## 1. 结论

10,000 key × 100B value，全量迭代器扫描一次：

| 指标 | before | after | 变化 |
|---|---:|---:|---:|
| 分配次数 | 1,886 allocs/op | **322 allocs/op** | **-82.9%** |
| 分配字节 | 1,065,900 B/op | **960,900 B/op** | -9.9% |
| 延迟 | 458–494µs/op | **392–411µs/op** | 约 -15% |

**一句话**：迭代器路径不能复用 entries（会被下一次换块覆盖），但按 block 大小预估容量后，每个 block 的 append 扩容从多次降为一次，全量扫描分配次数下降约 83%。

## 2. 代码改动

```go
func decodeBlock(data []byte) ([]kvEntry, error) {
    if len(data) == 0 { return nil, nil }
    hint := len(data) / 64
    if hint < 8 { hint = 8 }
    entries := make([]kvEntry, 0, hint)
    return decodeBlockTo(entries, data)
}
```

- `decodeBlock` 只服务迭代器/compaction 输入等“entries 会被保留”的路径，不能用 `sync.Pool`；
- 按 `len(data)/64` 预估容量，至少 8；
- 点查路径仍走 `blockEntriesPool`，两者互不影响。

### 为什么除数取 64

典型 entry 是 internal key（user key + 8B trailer）+ value + 两个长度前缀。100B value 时约 130B/entry，4KiB block 约 30 条；`len/64` 给出 64 的 cap，略高估但只多占几 KB，换取一次分配。value 很小时可能低估，仍会继续扩容；value 很大时高估，但 block 内条目少，浪费有限。

## 3. 结果

```text
before:
BenchmarkIteratorScanAllocs-18  2186  458066 ns/op  1065975 B/op  1886 allocs/op
BenchmarkIteratorScanAllocs-18  2596  473865 ns/op  1065875 B/op  1886 allocs/op
BenchmarkIteratorScanAllocs-18  2269  494059 ns/op  1065956 B/op  1886 allocs/op

after:
BenchmarkIteratorScanAllocs-18  2454  411272 ns/op   960996 B/op   322 allocs/op
BenchmarkIteratorScanAllocs-18  3069  392209 ns/op   960881 B/op   322 allocs/op
BenchmarkIteratorScanAllocs-18  2974  392872 ns/op   960895 B/op   322 allocs/op
```

## 4. 分析

1. **分配次数下降主要来自 decodeBlock**：原来每个 4KiB block 的 entries 从 nil 开始 append，多次扩容；预分配后每块一次分配。
2. **字节数只降 10%**：entries 的最终容量仍在，省的是扩容过程中的中间切片；分配次数对 GC 更关键。
3. **延迟约降 15%**：减少 allocator 与扩容拷贝；缓存热、无磁盘 I/O，收益主要来自内存路径。
4. **剩余 322 次分配**：迭代器/merge 结构、每个 block 的 entries、以及 `NewIterator` 每次重建的 merge 状态；继续优化需要更复杂的内存复用。

## 5. 测试

- `TestDecodeBlockToReuse` 等既有解码测试通过；
- 全量 LSM 测试通过。

## 6. 局限性与下一步

- 除数 64 是经验值，不同 value 大小/block 大小时最优值不同；
- 单机热 cache、10k key、100B value 场景；
- 下一步：compaction 端到端 benchmark、迭代器 merge 结构复用、table 生命周期引用计数。
