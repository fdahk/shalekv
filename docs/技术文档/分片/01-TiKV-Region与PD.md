# 01 TiKV Region 与 PD

> 一句话：TiKV 把 key 空间切成有序的 Region（默认约 96 MiB），每个 Region 是一个 Raft 组；PD 保存 Region 路由并负责调度。
> 这是「Range 分片 + Multi-Raft」最完整的开源参考。

---

## 1. 核心模型

| 概念 | 含义 |
|---|---|
| Region | key 的左闭右开区间 `[start_key, end_key)`，默认约 96 MiB |
| Peer | Region 的一个副本，落在某个 Store（TiKV 节点） |
| Leader | 该 Region 的 Raft leader，读写默认走 leader |
| Epoch | `conf_ver`（成员版本）+ `version`（分裂/合并版本） |
| PD | Placement Driver，保存 Region/Store 元数据并调度 |

- 一个 Store 上可以有多个 Region 的 Peer；
- 一个 Region 的 3 个 Peer 通常分布在不同 Store；
- PD 不存业务数据，只存元数据与调度状态。

---

## 2. 写路径

1. 客户端（TiDB/TiKV client）按 key 查 Region 缓存；
2. 请求发到 Region leader；
3. leader 追加 Raft log，复制到多数派；
4. commit 后 apply 到 RocksDB；
5. 返回客户端。

如果请求打到 follower：返回 `NotLeader` + leader 地址；客户端刷新缓存后重试。

---

## 3. 分裂与合并

### 3.1 分裂

- 触发：Region 大小超过 `region-split-size`（默认 96 MiB）、key 数、QPS 等；
- 流程：leader 收到 split 命令 → 通过 Raft 提交 split 日志 → 生成两个新 Region 的元数据 → PD 心跳上报 → PD 更新路由；
- 关键：split 是 Raft 日志的一部分，保证副本一致；旧 Region epoch 失效，客户端收到 `EpochStale` 后刷新。

### 3.2 合并

- 相邻小 Region 可以合并；需要 PD 调度与 Raft 日志；
- 合并期间要停写/迁移，避免跨 Region 写入；
- 合并减少元数据与心跳开销。

---

## 4. PD 的职责

| 职责 | 说明 |
|---|---|
| 路由 | 保存 Region → Peers/Leader |
| 调度 | leader 均衡、Region 均衡、容量均衡 |
| 热点 | 检测热点 Region，打散 leader/Peer |
| 故障 | 检测 Store 下线，补副本 |
| 元数据 | Region/Store 的版本与心跳 |

PD 本身是一个 Raft 集群（etcd 类似），保证元数据高可用。

---

## 5. 优点

- Range 分片支持有序 Scan；
- Multi-Raft 让每个 Region 独立复制，故障隔离；
- PD 把路由/调度集中，客户端简单；
- epoch 机制能拒绝旧路由写入；
- 生态成熟，资料多。

## 6. 缺点/代价

- PD 是额外依赖，必须高可用；
- Region 元数据随分片数增长，心跳/调度有开销；
- 热点 Region 需要 split + 调度，不能瞬间解决；
- split/merge 与写入并发复杂；
- 跨 Region 事务要额外事务层。

---

## 7. 对 shalekv 的启示

1. **直接采用 Range + Multi-Raft**：和 shalekv 的 Scan API 最匹配。
2. **先做静态 Region，再做动态 split/merge**：不要一上来做 PD 调度。
3. **epoch 必须从第一天就有**：哪怕路由是静态配置，也要有版本号。
4. **每个 Region 一个 Raft 组**：组 ID = Region ID；心跳批量发送。
5. **PD 可以先用配置文件/单点替代**：等 split/merge 稳定后再做元数据 Raft。

---

## 8. 读源码/文档入口

- TiKV Deep Dive：Region、Multi-Raft、PD 章节；
- TiKV 源码：`components/raftstore`（Region/Peer/Leader）、`components/pd_client`（路由缓存）；
- PD 源码：`server/cluster`（Region 树/调度）、`server/schedule`（调度器）。
