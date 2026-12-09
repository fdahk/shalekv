# 03 HBase meta 表路由

> 一句话：HBase 客户端先查 `hbase:meta` 找到 row key 所在 Region 和 RegionServer，再直连；meta 表本身也分片，位置存在 ZooKeeper。

---

## 1. 路由层级

```text
ZooKeeper
  └── hbase:meta 的位置
        └── hbase:meta 表（Region → RegionServer）
              └── 用户表 Region → RegionServer
```

- 客户端缓存 Region 路由（MetaCache）；
- Region 迁移/分裂后，缓存失效，重新查 meta；
- meta 表按 region key 分片，避免单点。

---

## 2. 一次请求的路径

1. 客户端查 MetaCache：命中 → 直连 RegionServer；
2. 未命中 → 查 `hbase:meta`，定位 Region；
3. 发送请求到 RegionServer；
4. RegionServer 发现 Region 不在本机 → `NotServingRegion`；
5. 客户端清缓存，重新查 meta，重试。

---

## 3. 关键机制

- **MetaCache**：客户端缓存 `regionName → RegionServer`；
- **meta 表**：系统表，存 Region 的 start/end key、server、状态；
- **ZooKeeper**：存 meta 表位置、集群状态、master 选举；
- **Region 迁移**：master 分配 Region 后，客户端通过错误码感知；
- **Scan**：按 Region 边界分段扫描，客户端合并。

---

## 4. 优点

- 目录表把路由集中，客户端逻辑简单；
- meta 表自身可分片，扩展性较好；
- Region 分裂/迁移对客户端透明；
- 与 HDFS 副本解耦。

## 5. 缺点/代价

- 多一次 meta 查询（可缓存）；
- meta 表是热点/瓶颈风险；
- 依赖 ZooKeeper；
- 迁移时错误码/重试要处理；
- 没有强一致路由版本（主要靠 Region 状态）。

---

## 6. 对 shalekv 的启示

1. **meta 表可以先用一个 Raft 组实现**：存 shard map，客户端/网关缓存。
2. **两级目录**：ZooKeeper → meta → 用户表；shalekv 可以用「元数据 Raft 组 → shard map」简化。
3. **错误码驱动刷新**：`NOT_SERVING`/`SHARD_MOVED`。
4. **Scan 按 shard 边界分段**：和 HBase Region 扫描类似。
5. **不要依赖 ZooKeeper**：用 Raft 元数据组替代。

---

## 7. 读源码/文档入口

- HBase 参考指南：hbase:meta、RegionServer、MetaCache；
- 源码：`hbase-client`（MetaCache/Connection）、`hbase-server`（RegionServer/HRegion）。
