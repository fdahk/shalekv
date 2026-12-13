# M3 Raft 自动快照报告（2026-12-13）

> 本轮把快照从“手动调用”变成可配置的自动触发：`applied - snapIndex >= SnapshotThreshold` 时创建快照并压缩日志。
> 环境见 [`env.txt`](M3-20261213-auto-snapshot/env.txt)，原始输出见 [`test.log`](M3-20261213-auto-snapshot/test.log)，复跑见 [`commands.sh`](M3-20261213-auto-snapshot/commands.sh)。

## 1. 结论

| 项 | 结果 |
|---|---|
| `SnapshotThreshold=3` | 写 6 条后自动触发快照 |
| `SnapshotIndex` | 非 0 |
| `FirstIndex` | `SnapshotIndex+1`，日志已压缩 |
| 手动再 Snapshot | 无副作用 |
| 竞态 | `-race` 通过 |

## 2. 实现

```go
type Config struct {
    ...
    SnapshotThreshold uint64
}
```

`applyCommitted` 在 applied 推进后：

```text
if applied - snapIndex >= threshold && sm implements Snapshotter {
    snapshotLocked()
}
```

- 复用 `snapshotLocked`，避免死锁；
- 快照失败设置 `r.err`，后续 Step/Propose 返回错误；
- 状态机不支持快照时自动跳过，不影响普通 Raft 使用；
- CLI：`-raft-snapshot-threshold N`（0 关闭）。

## 3. 测试

```text
TestRaftKVAutomaticSnapshot PASS
```

单节点集群、`SnapshotThreshold=3`：

1. 选主；
2. 写 6 个 key；
3. 断言 `SnapshotIndex > 0`；
4. 断言 `FirstIndex == SnapshotIndex+1`；
5. 再手动 `Snapshot()` 验证幂等路径。

## 4. 限制

- 阈值按“条数”而不是“字节/耗时”，大 value 场景需要改成字节阈值；
- 快照在 Raft 锁内执行，会阻塞心跳/复制；
- 仍是整包快照，没有分块；
- 没有快照保留多版本/回滚；
- 自动快照只解决日志增长，不解决成员变更/ReadIndex。

下一步：字节阈值/后台快照、成员变更、ReadIndex、分片。
