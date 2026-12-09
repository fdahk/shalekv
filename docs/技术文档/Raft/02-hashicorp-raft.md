# 02 hashicorp/raft

> 一句话：hashicorp/raft 是一个封装完整的 Go Raft 库，提供 `LogStore`/`StableStore`/`SnapshotStore`/`FSM`/`Transport` 接口，默认用 BoltDB；Consul、Nomad、Vault 在用。

---

## 1. 模块

| 接口/组件 | 职责 |
|---|---|
| `LogStore` | 日志存储（FirstIndex/LastIndex/GetLog/StoreLogs/DeleteRange） |
| `StableStore` | term/vote 等稳定状态 |
| `SnapshotStore` | 快照创建/加载 |
| `FSM` | 状态机 Apply/Snapshot/Restore |
| `Transport` | 节点间 RPC |
| `Raft` | 主对象：Apply/Bootstrap/AddVoter/RemoveServer |

---

## 2. 写路径

1. `raft.Apply(cmd)` 提交命令；
2. leader 追加日志到 `LogStore`；
3. 复制到多数派；
4. commit 后调用 `FSM.Apply`；
5. 返回 `ApplyFuture` 结果。

---

## 3. 快照与恢复

- `FSM.Snapshot()` 返回快照写入器；
- `SnapshotStore` 持久化快照；
- `FSM.Restore()` 从快照恢复；
- 日志超过阈值时自动快照/截断；
- 新节点通过 `InstallSnapshot` 追平。

---

## 4. 成员变更

- `AddVoter`/`AddNonvoter`/`RemoveServer`；
- 单步变更，内部处理配置日志；
- 支持 `Bootstrap` 初始化集群；
- 没有 joint consensus（实现较简单）。

---

## 5. 优点

- 接口完整，开箱可用；
- BoltDB 默认存储，部署简单；
- Consul/Nomad/Vault 工业验证；
- 快照/恢复/成员变更封装好；
- 代码可读性较好。

## 6. 缺点/代价

- 单组 Raft，Multi-Raft 要自己包多实例；
- 成员变更没有 joint consensus；
- BoltDB 写放大/性能限制；
- 与 etcd/raft 相比，状态机接口更重；
- 不适合超大规模组数。

---

## 7. 对 shalekv 的启示

1. **接口分层可参考**：LogStore/StableStore/SnapshotStore/FSM 分得很清楚。
2. **快照/恢复流程可照抄**：先快照，再截断日志。
3. **成员变更先做单步**：shalekv 第一版也可以单步，后续再 joint consensus。
4. **BoltDB 不适合 shalekv**：shalekv 有自己的 WAL/LSM，应该用 WAL 存日志。
5. **Multi-Raft 要自己封装**：每组一个 `Raft` 实例，共享 Transport。

---

## 8. 读源码入口

- `raft.go`：主对象/状态机；
- `log.go`：LogStore 接口；
- `fsm.go`：FSM 接口；
- `snapshot.go`：快照；
- `transport.go`：网络。
