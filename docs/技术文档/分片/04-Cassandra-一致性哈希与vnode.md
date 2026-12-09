# 04 Cassandra 一致性哈希与 vnode

> 一句话：Cassandra 用一致性哈希把 key 映射到 token ring，每个节点负责若干 token range；副本因子决定复制到哪些节点，gossip 传播拓扑，没有中心。
> 它是「去中心化 + 多副本 + 可调一致性」的代表。

---

## 1. 核心模型

| 概念 | 含义 |
|---|---|
| Partitioner | 把 key 映射成 token（Murmur3 等） |
| Token ring | 0..2^64-1 的哈希环 |
| vnode | 一个物理节点拥有多个 token，改善均衡 |
| Replica | 按 replication factor 顺时针选 N 个节点 |
| Coordinator | 接收请求并协调副本的节点 |
| Gossip | 节点间传播拓扑/状态 |
| Repair | 反熵，修复副本差异 |

- 没有 leader；任何节点都能做 coordinator；
- 一致性级别可调：ONE/QUORUM/ALL；
- 写通常走 coordinator → 所有副本；读按一致性级别协调。

---

## 2. 读写与一致性

### 写

1. 客户端算 token，发给某个 coordinator；
2. coordinator 按 replica 策略找到 N 个副本；
3. 并发写副本（或 hinted handoff 给暂时不可用节点）；
4. 达到一致性级别即返回。

### 读

1. coordinator 找副本；
2. 按一致性级别读 R 个副本；
3. 比较时间戳，返回最新；
4. 后台 read repair 修复旧副本。

---

## 3. 扩缩容与修复

- 加节点：分配新 token/vnode，迁移对应 range；
- 删节点：把 token 迁移到其他节点；
- 没有 split/merge：分片边界由 token 决定；
- Repair：Merkle tree 比较副本，修复差异；
- Compaction：STCS/LCS/TWCS 清理旧版本。

---

## 4. 优点

- 去中心化，无单点；
- 写可用性高，多 DC 友好；
- vnode 让负载均衡；
- 可调一致性，按业务取舍；
- 扩容只迁移相邻 token。

## 5. 缺点/代价

- 没有范围扫描效率（hash 打散）；
- 最终一致，跨副本冲突靠时间戳；
- Repair 成本高，反熵复杂；
- 没有跨行事务；
- 热点 key 仍然热。

---

## 6. 对 shalekv 的启示

1. **如果 shalekv 不需要 Scan**，一致性哈希/vnode 是可选路线；但它有 Scan，range 更合适。
2. **vnode 的均衡思想可借用**：即使 range 分片，也可以把热点 range 打散到不同 leader。
3. **可调一致性不适合 shalekv 的第一版**：先做线性一致，再考虑弱一致读。
4. **Repair 是长期成本**：如果做多副本，必须设计反熵/修复。
5. **不要用时间戳解决冲突**：shalekv 用 Raft 日志顺序，不需要 LWW。

---

## 7. 读源码/文档入口

- Cassandra 文档：Architecture > Dynamo、Storage Engine、Consistency；
- 源码：`org.apache.cassandra.locator`（token/replica）、`org.apache.cassandra.db`（Memtable/SSTable）、`org.apache.cassandra.repair`。
