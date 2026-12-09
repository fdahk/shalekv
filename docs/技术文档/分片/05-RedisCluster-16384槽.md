# 05 Redis Cluster 16384 槽

> 一句话：Redis Cluster 把 key 空间固定切成 16384 个 slot，`CRC16(key) % 16384` 决定槽；每个 master 负责一部分槽，客户端缓存槽映射，错误时按 `MOVED`/`ASK` 重定向。
> 它是「Hash 槽 + 客户端重定向」的代表。

---

## 1. 核心模型

| 概念 | 含义 |
|---|---|
| Slot | 0..16383，固定数量 |
| Key → Slot | `CRC16(key) % 16384` |
| Master | 负责一部分 slot，处理读写 |
| Replica | master 的从节点，故障时提升 |
| Cluster bus | 节点间二进制 gossip 协议 |
| MOVED | 槽已永久迁移到另一个节点 |
| ASK | 槽正在迁移，先问目标节点 |

- 槽数量固定，扩容时迁移槽而不是改哈希函数；
- 客户端必须支持 MOVED/ASK；
- 跨槽多 key 操作受限，除非用 hash tag。

---

## 2. 路由与重定向

1. 客户端启动时 `CLUSTER SLOTS`/`CLUSTER SHARDS` 拉取槽映射；
2. 请求按 key 算 slot，发到负责该槽的 master；
3. 如果槽已迁移：返回 `MOVED <slot> <host>:<port>`，客户端更新映射并重试；
4. 如果槽正在迁移：返回 `ASK <slot> <host>:<port>`，客户端临时重试目标节点，不更新映射。

---

## 3. 扩容与故障转移

- 加节点：把部分槽迁移到新节点；迁移以 slot 为单位；
- 迁移过程：`IMPORTING`/`MIGRATING` 状态；ASK 重定向；
- master 故障：replica 通过 cluster bus 选举提升；
- 没有强一致：故障切换可能丢最近写入（异步复制）。

---

## 4. 优点

- 槽数量固定，客户端实现简单；
- 扩容只迁移部分槽；
- 客户端原生支持，生态好；
- 吞吐高，部署简单；
- 与 Redis 命令兼容。

## 5. 缺点/代价

- 没有范围扫描；
- 跨槽多 key 操作受限；
- 异步复制，故障可能丢写；
- 槽迁移期间客户端要处理 ASK；
- 大 key/热 key 仍然热。

---

## 6. 对 shalekv 的启示

1. **如果 shalekv 要做 Redis Cluster 兼容**，可以直接用 16384 槽 + CRC16 + MOVED/ASK；但这是另一套分片模型，和 range 分片冲突。
2. **第一版不建议做 Cluster 协议**：单 endpoint + 网关更简单。
3. **hash tag 的思想可借用**：让相关 key 落同一分片，便于多 key 操作。
4. **故障转移的教训**：异步复制会丢写；shalekv 用 Raft，必须多数派提交后再返回。
5. **槽迁移的状态机**：IMPORTING/MIGRATING/ASK 可以作为分片迁移的参考。

---

## 7. 读源码/文档入口

- Redis 文档：Cluster specification、CLUSTER SLOTS、MOVED/ASK；
- 源码：`src/cluster.c`、`src/cluster_legacy.c`、`src/crc16.c`。
