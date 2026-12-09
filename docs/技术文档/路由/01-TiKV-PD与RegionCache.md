# 01 TiKV PD 与 Region Cache

> 一句话：TiKV 客户端从 PD 拉取 Region 路由并缓存，请求带 Region epoch 发往 leader；遇到 `NotLeader`/`EpochStale` 就刷新缓存并重试。

---

## 1. 路由表

| 字段 | 含义 |
|---|---|
| Region ID | 分片 ID |
| Start/End Key | range 边界 |
| Peers | 副本列表（Store ID/地址） |
| Leader | 当前 leader |
| RegionVerID | `conf_ver` + `version` |
| Epoch | 路由版本 |

客户端缓存 `Region → RegionVerID/Leader/Peers`；请求头带 epoch。

---

## 2. 一次请求的路径

1. 客户端按 key 二分查 Region cache；
2. 取 leader 地址，发请求（带 `region_id` + `region_epoch`）；
3. leader 校验 epoch：
   - epoch 匹配 → 处理；
   - 不匹配 → 返回 `EpochStale`；
4. 如果目标不是 leader → 返回 `NotLeader` + leader 地址；
5. 客户端更新缓存/回 PD 刷新，退避重试。

---

## 3. 缓存与失效

- 缓存粒度：Region；按 start key 排序，二分查找；
- 失效触发：`NotLeader`、`EpochStale`、`RegionNotFound`、网络错误；
- 刷新：向 PD 请求该 key 的最新 Region；
- 退避：指数退避 + 抖动，避免刷新风暴；
- 多副本：客户端可能缓存 follower，但请求最终要 leader。

---

## 4. 优点

- 客户端少一跳，延迟低；
- epoch 防止旧路由写入新 Region；
- PD 集中管理路由，客户端逻辑相对简单；
- 支持多 Region/多 Store 扩展。

## 5. 缺点/代价

- 客户端要维护缓存/重试/退避；
- PD 是额外依赖；
- 缓存不一致会带来重试放大；
- 多语言客户端都要实现一套。

---

## 6. 对 shalekv 的启示

1. **路由表必须有 epoch**：即使第一版是静态配置，也要有版本号。
2. **错误码要明确**：`NOT_LEADER`、`EPOCH_STALE`、`REGION_NOT_FOUND`，客户端才能正确重试。
3. **缓存 + 退避**：不要每次错误都全量刷新。
4. **第一版可以单 endpoint + 网关**：把 Region cache 放在网关里，客户端只连网关。
5. **后续再做智能客户端**：等协议/路由稳定后，再考虑客户端缓存。

---

## 7. 读源码/文档入口

- TiKV Deep Dive：Region、PD、Client；
- 源码：`components/pd_client`（Region cache/PD client）、`components/raftstore`（epoch 校验）。
