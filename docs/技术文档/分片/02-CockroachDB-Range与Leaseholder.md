# 02 CockroachDB Range 与 Leaseholder

> 一句话：CockroachDB 把 key 空间切成 Range（默认上限约 512 MiB），每个 Range 一个 Raft 组；读由 leaseholder 负责，写由 Raft leader 负责。
> 它是「Go + Raft + LSM」最接近 shalekv 技术栈的工业实现，但对外是 SQL。

---

## 1. 核心模型

| 概念 | 含义 |
|---|---|
| Range | key 的左闭右开区间，默认上限约 512 MiB |
| Replica | Range 的一个副本，落在某个 Store |
| Leaseholder | 持有 lease 的副本，负责读 |
| Raft leader | 负责写与日志复制 |
| Meta Range | 保存 Range descriptor 的元数据 Range |
| DistSender | 网关侧按 Range 拆分/路由请求 |

- leaseholder 与 Raft leader 可以是同一个副本，也可以不同；
- 读走 leaseholder，避免每次读都走 Raft；
- lease 有期限，依赖时钟假设。

---

## 2. 路由与请求

1. 客户端/SQL 网关把请求交给 DistSender；
2. DistSender 查 range cache，按 Range 拆分请求；
3. 读发往 leaseholder，写发往 Raft leader；
4. 如果 lease 变更，返回 `NotLeaseHolderError`；
5. DistSender 刷新 range cache，重试。

Range descriptor 存在 meta Range 中；meta Range 本身也是 Raft 复制的。

---

## 3. 分裂与再平衡

- Range 超过上限 → split；split 是 Raft 命令，生成两个新 Range；
- Range 太小/负载低 → merge；
- Store 容量/负载不均 → rebalance（迁移 Replica）；
- lease 可以在副本间转移，让读更本地化；
- 成员变更使用 joint consensus。

---

## 4. 优点

- Go 实现，和 shalekv 语言一致；
- Range + Raft + lease 的组合清晰；
- leaseholder 读降低读延迟；
- 支持 geo-partitioning、closed timestamp、follower read；
- 工业验证充分。

## 5. 缺点/代价

- 与 SQL/事务层深度耦合，代码难直接复用；
- Range cache/lease/clock 的交互复杂；
- split/merge/rebalance 的边界条件多；
- 读一致性依赖 lease 时钟假设；
- 完整系统体量巨大。

---

## 6. 对 shalekv 的启示

1. **读路径可以单独设计**：Raft leader 负责写，leaseholder 负责读；shalekv 可以先做 ReadIndex，再做 lease read。
2. **range cache 要有版本**：否则 lease 变更后会打旧副本。
3. **meta Range 的思路可借用**：把 shard map 存在一个元数据 Raft 组里。
4. **Go 代码结构可参考**：`kv/kvserver`、`kv/kvclient/kvcoord`（DistSender）、`roachpb`（RangeDescriptor）。
5. **不要照搬 SQL 层**：shalekv 只需要 KV 路由与 Raft。

---

## 7. 读源码/文档入口

- CockroachDB 文档：Architecture > Replication Layer、Distribution Layer；
- 源码：`pkg/kv/kvserver`（Replica/lease/range）、`pkg/kv/kvclient/kvcoord`（DistSender）、`pkg/roachpb`（RangeDescriptor）。
