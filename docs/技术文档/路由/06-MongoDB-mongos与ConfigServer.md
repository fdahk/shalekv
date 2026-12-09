# 06 MongoDB mongos 与 ConfigServer

> 一句话：MongoDB 用无状态 mongos 做路由层，config server 副本集存 chunk → shard 映射；客户端只连 mongos，分片细节被代理屏蔽。

---

## 1. 组件

| 组件 | 作用 |
|---|---|
| mongos | 无状态路由/查询合并 |
| config server | 存 chunk、shard、集合元数据（副本集） |
| shard | 每个 shard 是一个副本集 |
| chunk | shard key 的一段范围，默认几十 MB |
| balancer | 迁移 chunk，均衡负载 |

---

## 2. 一次请求的路径

1. 客户端连 mongos；
2. mongos 查 config server 的 chunk 映射（缓存）；
3. 按 shard key 路由到目标 shard；
4. 如果查询不带 shard key → scatter-gather 到所有 shard；
5. 合并结果返回客户端；
6. chunk 迁移时返回 `StaleShardVersion`，mongos 刷新后重试。

---

## 3. 分片与均衡

- shard key 可以是 range 或 hash；
- chunk 按 shard key 范围切；超过阈值 split；
- balancer 在 shard 间迁移 chunk；
- 迁移期间源/目标 shard 都可能收到请求，mongos 处理版本；
- config server 是副本集，保证元数据高可用。

---

## 4. 优点

- 代理层屏蔽分片，客户端简单；
- 支持 range/hash shard key；
- 查询路由/合并由 mongos 做；
- config server 高可用；
- 生态成熟。

## 5. 缺点/代价

- mongos 多一跳，可能成为瓶颈；
- 不带 shard key 的查询会 scatter-gather；
- chunk 迁移复杂；
- shard key 设计难；
- 跨 shard 事务有限。

---

## 6. 对 shalekv 的启示

1. **代理层是 shalekv 第一版的好选择**：redis-cli 只连网关，网关查 shard map。
2. **config server 可以是 Raft 元数据组**：存 shard map + epoch。
3. **chunk 迁移版本化**：`StaleShardVersion` 对应 shalekv 的 `EPOCH_STALE`。
4. **scatter-gather 要限制**：跨 shard 查询/扫描要限制 fan-out。
5. **shard key 设计**：range 分片下，单调 key 会热点，需要预分裂/盐化。

---

## 7. 读源码/文档入口

- MongoDB 文档：Sharding、mongos、Config Servers、Chunk Migration；
- 源码：`src/mongo/s`（mongos）、`src/mongo/db/s`（sharding/config）。
