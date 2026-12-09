# 05 Redis Cluster MOVED 与 ASK

> 一句话：Redis Cluster 客户端缓存 16384 个 slot 到节点的映射；请求打错节点时，服务端返回 `MOVED`（永久迁移）或 `ASK`（迁移中），客户端按重定向重试。

---

## 1. 路由表

| 字段 | 含义 |
|---|---|
| Slot | 0..16383 |
| Slot → Master | 哪个 master 负责 |
| Slot → Replicas | 从节点 |
| Cluster bus | 节点间 gossip |
| Epoch | 集群配置版本 |

客户端通过 `CLUSTER SLOTS`/`CLUSTER SHARDS` 拉取映射。

---

## 2. 一次请求的路径

1. 客户端算 `CRC16(key) % 16384`；
2. 查本地 slot map，发到对应 master；
3. 如果 slot 已迁移：`MOVED <slot> <host>:<port>` → 更新 map 并重试；
4. 如果 slot 正在迁移：`ASK <slot> <host>:<port>` → 临时重试目标节点，不更新 map；
5. 成功返回。

---

## 3. 迁移状态机

| 状态 | 含义 | 客户端行为 |
|---|---|---|
| Stable | 槽在源节点 | 正常请求 |
| Migrating | 源节点仍持有部分 key | 源节点返回 ASK |
| Importing | 目标节点接收 key | 接收 ASK 重试 |
| Moved | 槽已归目标节点 | 返回 MOVED，更新 map |

- 迁移以 key 为单位：`MIGRATE` 命令；
- 迁移完成后广播新配置；
- 客户端 map 过期时靠 MOVED/ASK 纠正。

---

## 4. 优点

- 客户端原生支持，生态好；
- 槽数量固定，扩容只迁移部分槽；
- 无代理，少一跳；
- 协议简单，易实现。

## 5. 缺点/代价

- 没有范围扫描；
- 跨槽多 key 操作受限；
- 客户端必须实现 MOVED/ASK；
- 迁移期间错误率/延迟上升；
- 异步复制可能丢写。

---

## 6. 对 shalekv 的启示

1. **如果做 Redis Cluster 兼容**：16384 槽 + CRC16 + MOVED/ASK 是标准答案。
2. **第一版不做 Cluster 协议**：单 endpoint + 网关更简单。
3. **迁移状态机可借鉴**：Stable/Migrating/Importing/Moved，shalekv 的 shard 迁移可以类似。
4. **客户端缓存要有版本**：否则 MOVED 风暴。
5. **强一致写不能学 Redis**：shalekv 用 Raft 多数派提交。

---

## 7. 读源码/文档入口

- Redis 文档：Cluster specification、CLUSTER SLOTS、MOVED/ASK；
- 源码：`src/cluster.c`、`src/cluster_legacy.c`、`src/crc16.c`。
