# 03 HBase Region 与 meta 表

> 一句话：HBase 按 row key range 把表切成 Region，RegionServer 负责读写；`hbase:meta` 存 Region → RegionServer 的映射，ZooKeeper 存 meta 的位置。
> 它是「Range 分片 + 目录路由 + HDFS 复制」的经典实现。

---

## 1. 核心模型

| 概念 | 含义 |
|---|---|
| Table | 逻辑表，按 row key 排序 |
| Region | 表的一段 row key 区间，GB 级 |
| RegionServer | 托管 Region 的进程 |
| `hbase:meta` | 系统表，存 Region → RegionServer |
| ZooKeeper | 存 meta 表位置、集群状态、租约 |
| HLog/WAL | RegionServer 的写前日志 |
| HFile | LSM 的 SSTable 格式，存 HDFS |

- 数据按 row key 字典序分布；
- 每个 Region 同一时间只由一个 RegionServer 服务；
- HDFS 负责副本，HBase 不做 Raft。

---

## 2. 读写路径

### 写

1. 客户端查 meta，找到目标 Region/RegionServer；
2. 写 HLog（WAL）→ 写 MemStore；
3. MemStore 满 → flush 成 HFile；
4. HFile 由 HDFS 复制保证持久性。

### 读

1. 查 MemStore → BlockCache → HFile；
2. 多个 HFile 可能包含同一 key 的不同版本，按时间戳合并；
3. 客户端缓存 Region 路由，Region 迁移后收到 `NotServingRegion` 再刷新。

---

## 3. 分裂与故障

- Region 超过 `hbase.hregion.max.filesize` → split 成两个 daughter Region；
- split 先创建 daughter 的元数据，再切换读路径；
- RegionServer 宕机：ZooKeeper 检测 → master 重新分配 Region → 重放 HLog；
- 没有 Raft：依赖 HDFS 副本 + WAL + ZooKeeper 协调。

---

## 4. 优点

- Range 分片天然支持 row key 范围扫描；
- meta 表把路由集中，客户端缓存简单；
- HFile/LSM 适合写多读多；
- HDFS 副本 + WAL 成熟；
- 生态大（Hadoop 生态）。

## 5. 缺点/代价

- 依赖 HDFS + ZooKeeper，部署重；
- Region 热点/分裂需要手工或自动策略；
- 没有 Multi-Raft，故障恢复依赖 HDFS 与 master；
- meta 表本身也可能成为瓶颈；
- 随机读性能受 HDFS/磁盘影响。

---

## 6. 对 shalekv 的启示

1. **meta 表可以简化路由**：shalekv 可以先把 shard map 放在一个系统表/元数据 Raft 组。
2. **Region split 的元数据先行**：先写 daughter 元数据，再切读路径，避免丢数据。
3. **WAL + HFile 的组合**：和 shalekv 的 WAL + SST 类似，可以直接对照。
4. **ZooKeeper 的角色**：shalekv 不需要 ZK，用 Raft 元数据组替代。
5. **不要学 HBase 的复制层**：HBase 用 HDFS 副本，shalekv 用 Raft 复制，语义不同。

---

## 7. 读源码/文档入口

- HBase 参考指南：Region Splitting、RegionServer、hbase:meta；
- 源码：`hbase-server`（RegionServer/HRegion）、`hbase-client`（MetaCache）、`hbase-hadoop-compat`（HFile）。
