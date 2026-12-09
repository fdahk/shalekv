# 02 CockroachDB DistSender 与 Lease

> 一句话：CockroachDB 的 DistSender 在网关侧按 Range 拆分请求，读走 leaseholder，写走 Raft leader；range cache 缓存 Range descriptor 与 lease，错误时刷新重试。

---

## 1. 路由表

| 字段 | 含义 |
|---|---|
| RangeDescriptor | Range ID、start/end key、replicas |
| Lease | 哪个副本是 leaseholder、租期 |
| RangeCache | 客户端/网关缓存 |
| DistSender | 按 Range 拆分/发送请求 |

---

## 2. 一次请求的路径

1. DistSender 按 key 查 range cache；
2. 读请求发 leaseholder，写请求发 Raft leader；
3. leaseholder 校验 lease：
   - lease 有效 → 读；
   - lease 变更 → `NotLeaseHolderError`；
4. DistSender 刷新 range cache，重试；
5. 跨 Range 请求按 Range 边界拆分，分别发送后合并。

---

## 3. 关键机制

- **Lease**：leaseholder 在租期内可以本地读，不必每次走 Raft；
- **Closed timestamp**：保证 follower 读不会读到未来数据；
- **Range cache**：缓存 descriptor + lease；lease 过期/变更时刷新；
- **Batch**：把多个请求合并发送，减少 RPC；
- **Retry**：`NotLeaseHolderError`、`RangeNotFound`、网络错误分别处理。

---

## 4. 优点

- 读延迟低（leaseholder 本地读）；
- Range 拆分/合并对上层透明；
- 批量/重试机制成熟；
- 支持 geo-partitioning/follower read。

## 5. 缺点/代价

- lease 依赖时钟假设；
- range cache/lease 交互复杂；
- 与 SQL/事务层深度耦合；
- 错误处理/重试逻辑多。

---

## 6. 对 shalekv 的启示

1. **读路径可以独立设计**：先 ReadIndex，再 lease read；不要一开始就做 lease。
2. **range cache 要有 lease/epoch 版本**：否则会打旧副本。
3. **批量发送**：网关可以把多个 key 的请求合并到一个 RPC。
4. **错误码分层**：`NOT_LEASEHOLDER`/`RANGE_NOT_FOUND`/`EPOCH_STALE`，分别重试。
5. **不要照搬 SQL 层**：shalekv 只需要 KV 路由。

---

## 7. 读源码/文档入口

- CockroachDB 文档：Architecture > Distribution Layer；
- 源码：`pkg/kv/kvclient/kvcoord`（DistSender）、`pkg/kv/kvserver`（lease/range）、`pkg/roachpb`（RangeDescriptor）。
