# M3 线性一致读（Barrier）报告（2026-12-13）

> 本轮给 Raft-backed KV 补 correctness-first 的线性一致读：leader 追加 noop 作为读屏障，等 apply 后再读。
> 环境见 [`env.txt`](M3-20261213-linearizable-read/env.txt)，原始测试见 [`test.log`](M3-20261213-linearizable-read/test.log)，复跑见 [`commands.sh`](M3-20261213-linearizable-read/commands.sh)。

## 1. 结论

| 场景 | 结果 |
|---|---|
| leader `GetLinearizable` | 返回已提交值 |
| follower `GetLinearizable` | 返回 `raft.ErrNotLeader`，要求客户端路由到 leader |
| 普通 `Get` | 仍是本地 stale read，保持低延迟 |

## 2. 实现

```go
func (r *Raft) Barrier(timeout time.Duration) error {
    // 仅 leader；追加 EntryNoop 并等待 applied
}

func (kv *KV) GetLinearizable(key []byte) ([]byte, error) {
    if err := kv.node.Barrier(kv.timeout); err != nil { return nil, err }
    return kv.engine.Get(key)
}
```

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant F as Followers
    participant SM as StateMachine
    C->>L: GetLinearizable(key)
    L->>L: append noop(index)
    L->>F: AppendEntries(noop)
    F-->>L: 多数派 match
    L->>L: commit=index, apply
    L->>SM: apply 之前的 committed entries
    L-->>C: 本地读 key
```

### 为什么先这样做

- 正确性优先：noop 经过多数派复制并 commit，保证读之前所有已提交写都已 apply；
- 实现简单：复用现有 Propose/WaitApplied，不需要新的 quorum 确认协议；
- 代价明确：每次线性读多写一条日志，吞吐低于 ReadIndex/Lease Read。

## 3. 测试

```text
TestRaftKVLinearizableRead PASS
```

- 三节点选主后 Put `a=1`；
- leader 线性读得到 `1`；
- 两个 follower 线性读返回 `ErrNotLeader`。

## 4. 局限性与下一步

- 不是 ReadIndex：多写一条 noop，读放大会增加；
- follower 不转发，客户端必须知道 leader；
- 不支持 Lease Read，leader 仍可能在网络分区时短暂误判；
- 下一步：ReadIndex（记录 commit index，向多数派确认后本地等待 apply）、leader lease、FollowerRead（带安全边界）。
