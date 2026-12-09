# 路由：业界方案逐篇分析

> 本目录按「一个业界方案一篇」组织。先读 `00` 总览，再按需读具体系统。
> 统一关注：路由表来源、客户端/代理/服务端转发、缓存与失效、错误码、重试、跨分片。

| 文档 | 路由方式 | 代表系统 | 一句话 |
|---|---|---|---|
| [00 路由方案总览与对比](00-路由方案总览与对比.md) | 横向对比 | — | 客户端/代理/meta 表/gossip 的取舍 |
| [01 TiKV PD 与 Region Cache](01-TiKV-PD与RegionCache.md) | 客户端智能路由 | TiKV | PD 下发 Region，客户端缓存 + epoch |
| [02 CockroachDB DistSender 与 Lease](02-CockroachDB-DistSender与Lease.md) | 网关路由 | CockroachDB | DistSender 按 Range 拆分，leaseholder 读 |
| [03 HBase meta 表路由](03-HBase-meta表路由.md) | 目录表 | HBase | 先查 hbase:meta，再直连 RegionServer |
| [04 Cassandra TokenAware 与 Gossip](04-Cassandra-TokenAware与Gossip.md) | 去中心化 | Cassandra | 客户端算 token，gossip 传播拓扑 |
| [05 Redis Cluster MOVED 与 ASK](05-RedisCluster-MOVED与ASK.md) | 槽位 + 重定向 | Redis Cluster | 客户端缓存 slot map，MOVED/ASK |
| [06 MongoDB mongos 与 ConfigServer](06-MongoDB-mongos与ConfigServer.md) | 代理 | MongoDB | mongos 查 config server，转发 shard |

## 阅读建议

- 想做 **强一致 + 有序**：01/02/03。
- 想做 **去中心化**：04。
- 想做 **Redis 兼容**：05。
- 想做 **代理屏蔽分片**：06。
