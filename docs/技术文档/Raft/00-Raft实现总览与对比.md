# 01 Raft 实现方案与业界对比

> 本文回答：Raft 到底要写哪些模块？etcd/raft、hashicorp/raft、raft-rs、CockroachDB、Dragonboat 各自怎么实现？shalekv 是自研还是用库？如果自研，按什么顺序写、怎么测？

---

## 1. Raft 的边界

Raft 解决的是**复制日志的一致性**：

- 选主（leader election）；
- 日志复制（log replication）；
- 提交与应用（commit / apply）；
- 快照（log compaction）；
- 成员变更（membership change）；
- 线性一致读（ReadIndex / lease read）。

Raft **不解决**：

- 分片（sharding）——那是分片层；
- 事务（跨 key ACID）——那是事务层；
- 路由（key → shard）——那是路由层；
- 存储引擎（WAL/SST）——Raft 只依赖一个日志存储接口。

---

## 2. 一个 Raft 实现的模块划分

| 模块 | 职责 | 关键问题 |
|---|---|---|
| 状态机 | Follower/Candidate/Leader；term/vote | 选举安全、脑裂 |
| 日志 | append/truncate/commit | log matching、持久化 |
| 复制 | AppendEntries、next/match | 回退、批量、流水线 |
| 持久化 | hard state + log + snapshot | fsync 顺序、崩溃恢复 |
| 快照 | 创建/安装/截断 | 一致性、分块、异步 |
| 成员变更 | 单步/联合共识、learner | 配置安全、quorum |
| 读路径 | ReadIndex/lease read | 线性一致、延迟 |
| 传输 | RPC、连接、批处理 | 超时、背压、分区 |
| 测试 | 故障注入、模型检查 | 可复现、覆盖 |

---

## 3. 业界实现对比

| 实现 | 语言 | 定位 | 日志存储 | 快照 | 成员变更 | 读路径 | 特点 |
|---|---|---|---|---|---|---|---|
| **etcd-io/raft** | Go | 可复用库 | 外部提供（etcd 用 WAL） | 外部触发 | 单步/联合 | ReadIndex | 工业验证最广；不含网络/存储 |
| **hashicorp/raft** | Go | 可复用库 | BoltDB/自定义 | 内置 | 单步 | leader lease/ReadIndex | Consul/Nomad/Vault 使用；封装简单 |
| **TiKV raft-rs** | Rust | 可复用库 | 外部（RocksDB/raft-engine） | 外部触发 | 联合共识 | ReadIndex/lease | Multi-Raft、批处理、异步 |
| **CockroachDB raft** | Go | 内置 | RocksDB/Pebble | 内置 | 联合共识 | leaseholder | Range 级 Multi-Raft；与 SQL 深度耦合 |
| **Dragonboat** | Go | 可复用库 | 自研/外部 | 内置 | 单步/联合 | ReadIndex | 多组 Raft、高吞吐 |
| **Apache Ratis** | Java | 可复用库 | 外部 | 内置 | 单步/联合 | ReadIndex | Hadoop/Ozone 生态 |
| **SOFAJRaft** | Java | 可复用库 | 外部 | 内置 | 单步/联合 | ReadIndex | Ant Group；高性能 |
| **braft** | C++ | 可复用库 | 外部 | 内置 | 单步/联合 | ReadIndex | 百度 BRPC 生态 |
| **Openraft** | Rust | 可复用库 | 外部 | 内置 | 联合共识 | ReadIndex | 现代 Rust 实现 |
| **Kafka KRaft** | Java | 内置 | 自研日志 | 内置 | 单步/联合 | ReadIndex | 只做元数据共识，不做数据复制 |

### 3.1 etcd-io/raft：最值得读的 Go 实现

- 纯状态机库：输入 `raft.Ready`，输出消息/日志/快照；存储和网络由调用方实现。
- 关键文件：`raft.go`（状态机 switch）、`log.go`（日志）、`read_only.go`（ReadIndex）、`confchange/`（成员变更）、`tracker/`（Progress）。
- 设计要点：
  - `Ready` 结构把“要持久化的 hard state/log entries”“要发送的消息”“要应用的 committed entries”“要创建/安装的快照”打包；
  - 调用方必须先持久化 hard state + log，再发送消息；
  - ReadIndex 通过 `readOnly` 队列 + heartbeat 确认 leader 地位。
- 适合：想理解工业级 Raft 的接口分层；但直接拿来用需要自己写 WAL/网络/状态机。

### 3.2 hashicorp/raft：工程封装最完整

- 内置 `LogStore`/`StableStore`/`SnapshotStore` 接口，默认 BoltDB。
- 提供 `FSM`、`Transport`、`Snapshot`、`Observer` 等抽象；Consul/Nomad/Vault 在用。
- 设计要点：
  - 日志与 stable state 分开存；
  - 快照由 FSM 触发，支持 `Restore`；
  - 成员变更通过 `AddVoter/RemoveServer`。
- 适合：想快速做一个可靠的 Raft 服务；但定制 Multi-Raft 较难。

### 3.3 TiKV raft-rs：Multi-Raft 的参考

- Rust 实现，支持多组 Raft、批处理、异步。
- 与 `raft-engine`（专用日志存储）配合，日志写入批量、可 purge。
- 设计要点：
  - `RawNode` 接口，`Ready` 批量处理；
  - 每组 Raft 独立，但共享网络/线程池；
  - 支持 `ConfChangeV2`、joint consensus。
- 适合：做 Multi-Raft/分片时的架构参考；但语言是 Rust。

### 3.4 CockroachDB：Range 级 Raft

- 每个 Range 一个 Raft 组；Raft 与 leaseholder、closed timestamp、SQL 深度耦合。
- 读走 leaseholder，写走 Raft leader；`NotLeaseHolderError` 触发重试。
- 设计要点：
  - Range descriptor + Raft group + lease 三者绑定；
  - 成员变更用 joint consensus；
  - 快照通过 `Snapshot` RPC 分块传输。
- 适合：Go + Range 分片的架构参考；但代码与 SQL 耦合深，不宜直接抄。

### 3.5 Dragonboat：多组 Raft 的 Go 实现

- 一个进程内管理多组 Raft；支持高吞吐、批量、快照。
- 适合：需要 Multi-Raft 但又想用 Go 库的场景。

---

## 4. 关键设计取舍

| 维度 | 选项 | 取舍 |
|---|---|---|
| 日志存储 | WAL / RocksDB / 专用 raft-engine | WAL 简单；RocksDB 复用；raft-engine 为 Raft 优化 |
| 持久化顺序 | 先 log 后发消息 / 先发消息后 log | 必须先持久化 hard state + log，再回复/发送 |
| 快照 | 全量 / 增量；同步 / 异步 | 全量简单；增量复杂；异步避免阻塞 |
| 成员变更 | 单步 / 联合共识 | 单步简单但有安全窗口；联合共识安全但复杂 |
| 读路径 | ReadIndex / lease read / follower read | ReadIndex 安全但多一次 heartbeat；lease 快但依赖时钟 |
| Multi-Raft | 单组 / 每组独立 / 共享线程池 | 单组简单；多组要批处理/隔离 |
| 传输 | gRPC / 自定义 RPC | gRPC 生态好；自定义可控 |
| 测试 | 单测 / 故障注入 / 模型检查 | 必须做故障注入；有条件做 TLA+ |

---

## 5. shalekv 的实现方案

### 5.1 自研还是用库

| 方案 | 优点 | 缺点 | 建议 |
|---|---|---|---|
| 自研 | 学习价值最高；可控 | 容易踩坑；周期长 | **主方案**（项目定位是自研） |
| etcd/raft | 工业验证；快 | 学习价值低；要自己写存储/网络 | 作为参考实现/对照 |
| hashicorp/raft | 封装全；快 | Multi-Raft 难 | 作为第二参考 |

**建议**：自研核心状态机 + 日志 + 传输；用 etcd/raft 的 `Ready` 分层作为接口参考；不要直接抄代码。

### 5.2 模块结构

```text
internal/raft/
  state.go        // term/vote/commit/apply
  log.go          // entries, append, truncate, match
  election.go     // timeout, vote, become leader
  replication.go  // AppendEntries, next/match, batching
  persist.go      // hard state + log + snapshot 持久化
  snapshot.go     // create/install/truncate
  membership.go   // add/remove/learner, joint consensus
  readindex.go    // ReadIndex/lease read
  transport.go    // RPC client/server
  node.go         // 对外接口: Propose, Ready, Step
```

### 5.3 核心数据结构

```go
type HardState struct {
    Term     uint64
    VotedFor uint64
    Commit   uint64
}

type LogEntry struct {
    Term  uint64
    Index uint64
    Type  EntryType // Normal, ConfChange, Noop
    Data  []byte
}

type Progress struct {
    Match uint64
    Next  uint64
    State ProgressState // Probe, Replicate, Snapshot
}

type Raft struct {
    id        uint64
    peers     []uint64
    state     State // Follower/Candidate/Leader
    hard      HardState
    log       LogStore
    sm        StateMachine
    progress  map[uint64]*Progress
    applyCh   chan []LogEntry
    transport Transport
}
```

### 5.4 RPC 与持久化

| RPC | 请求 | 响应 | 持久化要求 |
|---|---|---|---|
| `RequestVote` | term, candidateId, lastLogIndex/Term | term, voteGranted | 先持久化 term/vote 再回复 |
| `AppendEntries` | term, leaderId, prevIndex/Term, entries, commit | term, success, matchIndex | 先持久化 entries 再回复 |
| `InstallSnapshot` | term, leaderId, lastIncludedIndex/Term, data | term, success | 先持久化快照元数据再回复 |

- 所有 RPC 都要带 term；term 更大则更新自己并转 Follower；
- 日志写入必须 fsync 后才能回复 success；
- 快照安装要原子替换，不能半写；
- 启动恢复：加载 hard state + 最后快照 + 重放日志。

### 5.5 应用与读路径

- **Apply**：Leader 提交后，把 committed entries 放到 `applyCh`，状态机按 index 顺序 apply；apply 必须幂等。
- **ReadIndex**：
  1. Leader 记录当前 commit index；
  2. 向多数派发 heartbeat 确认自己仍是 leader；
  3. 等待状态机 apply 到该 index；
  4. 返回读结果。
- **Lease Read**：Leader 在 lease 期内直接读；依赖时钟假设，需明确时钟漂移边界。
- **Follower Read**：可选；需要向 leader 取 ReadIndex 或使用 bounded staleness。

### 5.6 成员变更

- 第一版：单步变更（一次加/删一个节点），实现简单；
- 第二版：joint consensus（C_old,new），保证变更期间 quorum 交集；
- 支持 learner/non-voter：新节点先追日志，不参与投票；
- 变更必须走 Raft 日志，不能直接改配置。

### 5.7 Multi-Raft

- 每个 shard 一个 Raft 组；组 ID = shard ID；
- 共享传输层/线程池，但每组独立状态；
- 心跳按组批量发送，避免组数多时心跳风暴；
- leader 均衡由上层调度器负责，Raft 本身不做；
- 快照/日志按组隔离，避免互相影响。

### 5.8 测试计划

| 测试 | 方法 | 通过标准 |
|---|---|---|
| 选举 | 随机 kill leader | 5s 内选出新 leader |
| 日志复制 | 并发写 + 随机分区 | 已提交日志不丢 |
| 日志回退 | 旧 leader 带未提交日志回归 | 未提交日志被截断 |
| 快照 | 日志截断 + 新节点加入 | 快照安装后状态一致 |
| 成员变更 | 3→5→3 | 变更期间不丢写 |
| 线性一致读 | Porcupine 检查历史 | 无违例 |
| 崩溃恢复 | kill -9 + 重启 | hard state/log 恢复正确 |

---

## 6. 路线图与风险

| 周 | 工作 | 交付 |
|---|---|---|
| W1 | 状态机 + 选举 | 3 节点选主 |
| W2 | 日志复制 + 提交 | 并发写一致 |
| W3 | 持久化 + 恢复 | kill -9 不丢已提交 |
| W4 | 快照 + 日志截断 | 新节点追平 |
| W5 | 成员变更 | 3→5→3 |
| W6 | ReadIndex/lease read | 线性一致读 |
| W7 | Multi-Raft | 每组独立 |
| W8 | 故障注入 + 报告 | 分区/宕机/恢复 |

**风险**：

- 选举安全：§5.4.1 选举限制必须实现；
- 提交安全：只能提交当前 term 的日志（Figure 8）；
- 日志回退：nextIndex 回退要正确；
- 快照一致性：安装快照要与日志截断原子；
- 成员变更：单步变更的安全窗口要写清；
- 读一致性：lease read 的时钟假设不能忽略；
- 性能：批量/流水线不做，吞吐上不去；
- 范围：不要一开始做 Multi-Raft + 动态成员变更，先单组跑稳。
