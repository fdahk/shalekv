# M3 Raft 单步成员变更报告（2026-12-13）

> 本轮实现最小成员增删：配置单独持久化，变更作为 `EntryConfChange` 走 Raft 日志，apply 后更新 peers/quorum。
> 重要：**没有 joint consensus**，只适合教学与一次一个变更的实验；生产级实现需要联合共识/learner。
> 环境见 [`env.txt`](M3-20261213-raft-membership/env.txt)，原始输出见 [`test.log`](M3-20261213-raft-membership/test.log)，复跑见 [`commands.sh`](M3-20261213-raft-membership/commands.sh)。

## 1. 结论

| 场景 | 结果 |
|---|---|
| 配置持久化 | `SaveConfig([1,2,3])` 重启后读回 |
| 3 节点加节点 4 | `ChangeMembership(4,true)` 提交，leader peers 变 `[1,2,3,4]` |
| 新节点追平 | 节点 4 被加入后通过 AppendEntries 补齐，写入 `after-add` 后一致 |
| 移除节点 3 | leader peers 变 `[1,2,4]`，quorum 从 2/3 变 2/3（3 节点中缺 1 仍可） |
| 错误路径 | 移除自己/重复添加/移除不存在/`follower` 发起都返回明确错误 |
| 竞态 | `-race` 通过 |

## 2. 实现

### 动态 peers

```text
Config.Peers（启动参数） 
    -> NewRaft 优先 LoadConfig()
    -> r.peers（运行时唯一成员视图）
    -> quorum = len(r.peers)/2 + 1
```

- 所有 tick、选举、复制、commit 统计都改用 `r.peers`；
- `ChangeMembership` 只允许 leader、一次一个、禁止移除自身、禁止移除最后一个节点；
- 变更作为 `EntryConfChange` 追加，提交后才 apply；
- apply 时：
  - add：追加 peer、持久化配置、初始化 `Progress{Next:last+1}`、立即 `sendAppend`；
  - remove：删除 peer/progress、持久化配置；
- 配置写入 `raft.config`（临时文件 + fsync + rename + 目录 fsync）。

### 新节点加入

```mermaid
sequenceDiagram
    participant L as Leader(1,2,3)
    participant N as New Node 4
    L->>L: append ConfChange(add 4)
    L->>L: commit with old quorum (1,2)
    L->>L: apply: peers=[1,2,3,4], progress[4]
    L->>N: AppendEntries(entries from 1, commit)
    N->>N: append + commit + apply ConfChange
    N-->>L: AppendResp(match)
```

新节点 4 以完整成员视图启动，但加入前不 tick/不竞选；leader 加入后把日志推给它。

## 3. 测试

```text
TestStorageConfigRoundTrip PASS
TestRaftMembershipChange   PASS
```

`TestRaftMembershipChange` 明确验证：

- 加节点 4 后 leader peers 包含 4；
- 节点 4 的 applied 追上 leader；
- 写 `after-add` 后 4 个节点状态机一致；
- 移除节点 3 后 leader peers 为 `[1,2,4]`，节点 4 也删除 3；
- 写 `after-remove` 后 1/2/4 状态机一致。

## 4. 安全限制（必须明确）

- **无 joint consensus**：配置切换瞬间 quorum 从旧集合直接变新集合，网络分区下可能选出两个 leader；
- 一次只允许一个变更，但**没有跨 leader 的 pending 保护**；
- 禁止移除 leader 自身，避免单步变更下 leader 立即失联；
- 新节点需要运维预先给它完整 `Peers` 配置；
- 加一个落后很远的新节点会提高 quorum，可能暂时降低可用性；
- 没有 learner（不参与投票的追赶节点）；
- 未接入 CLI/自动化运维；测试是内存网络。

## 5. 下一步

1. 联合共识或 learner + 自动提升；
2. 成员变更的 CLI/HTTP 管理接口；
3. ReadIndex；
4. 分片路由；
5. 网络分区 chaos。
