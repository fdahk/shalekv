# 06 Twemproxy 与 Codis（代理分片）

> 一句话：Twemproxy/Codis 用代理层做 Redis 分片：客户端只连代理，代理按 key 哈希转发到后端 Redis；优点是客户端简单，缺点是代理瓶颈/跨 key 限制。

---

## 1. Twemproxy

| 维度 | 设计 |
|---|---|
| 定位 | 轻量代理 |
| 分片 | 一致性哈希/取模 |
| 协议 | RESP |
| 多 key | 受限（同分片） |
| 高可用 | 依赖外部 |
| 配置 | 静态 |

- 客户端连 Twemproxy；代理按 key 选后端；
- 不支持动态扩缩容；
- 不支持事务/多 key 跨分片；
- 适合简单缓存分片。

---

## 2. Codis

| 组件 | 职责 |
|---|---|
| Codis Proxy | 接收客户端请求，按 slot 转发 |
| Codis Dashboard | 管理集群/迁移 |
| Codis Server | 基于 Redis 的存储节点 |
| ZooKeeper/Etcd | 元数据/协调 |
| Codis FE | Web UI |

- 1024 个 slot（Codis 自己的分片）；
- 支持在线迁移 slot；
- 代理层屏蔽分片；
- 国内广泛使用。

---

## 3. 优点

- 客户端简单（不用改代码）；
- 分片逻辑集中；
- 可以动态扩缩容（Codis）；
- 支持多语言客户端；
- 代理层可做限流/监控。

## 4. 缺点/代价

- 多一跳，代理可能成为瓶颈；
- 跨分片多 key 操作受限；
- 代理高可用要额外设计；
- Twemproxy 不支持动态扩容；
- Codis 组件多，运维复杂。

---

## 5. 对 shalekv 的启示

1. **第一版用代理/网关**：redis-cli 只连网关，网关做 shard 路由。
2. **代理层要做高可用**：多实例 + 健康检查。
3. **跨分片限制要写清**：MGET/MSET/事务只支持同 shard。
4. **Codis 的 slot 迁移**：可以参考 shard 迁移状态机。
5. **不要同时做代理和 Cluster 协议**：选一条路线。

---

## 6. 读文档入口

- Twemproxy README：配置/分片/限制；
- Codis 文档：Proxy、Dashboard、Slot 迁移；
- 源码：`twemproxy/src`、`Codis/src/proxy`。
