# 分片：业界方案逐篇分析

> 本目录按「一个业界方案一篇」组织。先读 `00` 总览建立取舍框架，再按需读具体系统。
> 统一关注：分片单位、元数据、分裂/合并、再平衡、复制、热点、跨分片操作。

| 文档 | 方案类型 | 代表系统 | 一句话 |
|---|---|---|---|
| [00 分片方案总览与对比](00-分片方案总览与对比.md) | 横向对比 | TiKV/CockroachDB/HBase/Cassandra/Redis/DynamoDB | range/hash/一致性哈希/目录的取舍 |
| [01 TiKV Region 与 PD](01-TiKV-Region与PD.md) | Range + Multi-Raft | TiKV | Region 是 range 分片，PD 管路由与调度 |
| [02 CockroachDB Range 与 Leaseholder](02-CockroachDB-Range与Leaseholder.md) | Range + Lease | CockroachDB | Range 分片，leaseholder 负责读 |
| [03 HBase Region 与 meta 表](03-HBase-Region与meta表.md) | Range + 目录 | HBase | Region 按 row key 切，meta 表做路由 |
| [04 Cassandra 一致性哈希与 vnode](04-Cassandra-一致性哈希与vnode.md) | 一致性哈希 | Cassandra | 去中心化 token ring，多副本可调一致性 |
| [05 Redis Cluster 16384 槽](05-RedisCluster-16384槽.md) | Hash 槽 | Redis Cluster | CRC16 固定槽位，MOVED/ASK 重定向 |
| [06 DynamoDB 哈希分区](06-DynamoDB-哈希分区与自适应容量.md) | Hash 分区 | DynamoDB | partition key 哈希，全托管自适应 |

## 阅读建议

- 想做 **有序 Scan + 强一致**：读 01/02/03，选 range 路线。
- 想做 **去中心化/多 DC**：读 04，理解 vnode 与 repair。
- 想做 **Redis 兼容**：读 05，理解槽位与重定向。
- 想做 **全托管/无服务器**：读 06，理解 partition key 设计与热点。
