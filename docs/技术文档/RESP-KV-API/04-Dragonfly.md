# 04 Dragonfly

> 一句话：Dragonfly 是一个多线程、shared-nothing 的 Redis 兼容内存存储，用 DashTable 分片和线程本地数据结构提升单机吞吐/内存效率。

---

## 1. 核心设计

| 维度 | 设计 |
|---|---|
| 线程模型 | 多线程，shared-nothing |
| 数据分片 | key 哈希到 shard，线程本地 |
| 数据结构 | DashTable（分片哈希表） |
| 协议 | RESP2/3，兼容 Redis |
| 持久化 | 快照/复制（视版本） |
| 集群 | 兼容/扩展 |

---

## 2. 为什么快

- 每个线程管理自己的 shard，减少锁；
- DashTable 支持高并发/增量 rehash；
- 多线程网络 IO；
- 内存紧凑，减少分配/碎片；
- 避免 fork/COW 的开销（视持久化方案）。

---

## 3. 优点

- 多核利用率高；
- 内存效率好；
- 兼容 Redis 客户端；
- 适合高吞吐缓存场景；
- 现代 C++ 实现。

## 4. 缺点/代价

- 与 Redis 语义有差异（部分命令/事务/脚本）；
- 多线程调试复杂；
- 生态/资料少于 Redis；
- 集群/持久化能力视版本；
- 不是“完整 Redis”。

---

## 5. 对 shalekv 的启示

1. **shared-nothing 分片**：按 key 分 shard，线程本地，减少锁。
2. **DashTable 的思想**：增量 rehash、分片哈希，适合高并发。
3. **协议兼容层独立**：Dragonfly 的协议层与存储层分离，shalekv 也应如此。
4. **不要一开始 shared-nothing**：shalekv 先单写锁跑对，再按 shard 分线程。
5. **兼容性边界要写清**：事务/脚本/阻塞命令可能不支持。

---

## 6. 读文档入口

- Dragonfly 文档：Architecture、DashTable、Commands；
- 源码：`src/server`（网络/命令）、`src/core`（DashTable/存储）。
