# 04 Cassandra TokenAware 与 Gossip

> 一句话：Cassandra 客户端用 token-aware 策略直接算出 key 的副本，发给其中一个 coordinator；拓扑和节点状态通过 gossip 传播，没有中心路由表。

---

## 1. 路由要素

| 要素 | 作用 |
|---|---|
| Partitioner | key → token |
| Token ring | 副本选择 |
| Replication strategy | 决定副本落在哪些节点/DC |
| Gossip | 传播节点状态/拓扑 |
| Coordinator | 接收请求并协调副本 |

---

## 2. 一次请求的路径

1. 客户端算 token；
2. 按 replication strategy 找到 N 个副本；
3. 选一个副本作为 coordinator（token-aware 通常选本地 DC 的副本）；
4. coordinator 按一致性级别读写副本；
5. 失败节点用 hinted handoff/重试；
6. 后台 read repair/repair 修复差异。

---

## 3. 关键机制

- **Token-aware**：客户端知道 token ring，避免随机挑节点再转发；
- **Gossip**：节点每秒交换状态，收敛拓扑；
- **Consistency level**：ONE/QUORUM/ALL，决定读几个副本；
- **Hinted handoff**：暂时不可用节点的写先存本地，后续重放；
- **Read repair**：读时发现旧副本，后台修复；
- **Anti-entropy repair**：Merkle tree 比较，修复全量差异。

---

## 4. 优点

- 无中心，客户端可直连副本；
- 多 DC/多租户友好；
- 可用性高，写不依赖 leader；
- 扩缩容只迁移 token range。

## 5. 缺点/代价

- 元数据收敛有延迟；
- 一致性弱，冲突靠时间戳；
- Repair 成本高；
- 没有范围扫描；
- 客户端要理解 token/replica 策略。

---

## 6. 对 shalekv 的启示

1. **shalekv 不需要 gossip**：Raft 元数据组提供强一致路由。
2. **token-aware 的思想可借用**：网关可以按 key hash 直接选 shard，减少一跳。
3. **一致性级别不适合第一版**：先做线性一致，再考虑弱一致读。
4. **Repair 是长期成本**：如果做多副本，必须有反熵。
5. **不要用时间戳解决冲突**：Raft 日志顺序更简单。

---

## 7. 读源码/文档入口

- Cassandra 文档：Architecture > Dynamo、Data Distribution、Consistency；
- 源码：`org.apache.cassandra.locator`（token/replica）、`org.apache.cassandra.gms`（gossip）、`org.apache.cassandra.repair`。
