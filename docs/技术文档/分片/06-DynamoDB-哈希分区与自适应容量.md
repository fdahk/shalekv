# 06 DynamoDB 哈希分区与自适应容量

> 一句话：DynamoDB 按 partition key 的哈希把数据分到内部 partition，sort key 决定 partition 内顺序；分区、复制、扩缩容全部托管，用户只设计 key。
> 它是「全托管 hash 分区 + 自适应容量」的代表，内部实现不公开，但设计思想可借鉴。

---

## 1. 核心模型

| 概念 | 含义 |
|---|---|
| Partition key | 必填，哈希后决定 partition |
| Sort key | 可选，partition 内排序 |
| Item | 一条记录，最大 400KB |
| Partition | 内部存储/吞吐单元，自动分裂 |
| Adaptive capacity | 热点 partition 自动借用其他 partition 容量 |
| GSI/LSI | 全局/本地二级索引 |

- 相同 partition key 的记录落在同一 partition；
- sort key 让同一 partition 内可按范围查询；
- 读写容量按 RCU/WCU 计费。

---

## 2. 分区与扩展

- 按 partition key 哈希分散；
- partition 随数据量/吞吐自动 split；
- 热点 partition 会被限流；adaptive capacity 缓解短时热点；
- 复制默认跨 3 个 AZ；
- 读有一致性读/强一致读（强一致读成本更高）。

---

## 3. 优点

- 完全托管，无需运维；
- 按需/预置容量，弹性好；
- 多 AZ 复制，持久性高；
- 二级索引、TTL、Streams 等生态完整；
- 适合不可预测流量。

## 4. 缺点/代价

- partition key 设计不好会热点；
- 单 item 400KB 限制；
- 跨 partition 事务有限（TransactWriteItems 有上限）；
- 成本随读写量上升；
- 内部实现不公开，不可自建。

---

## 5. 对 shalekv 的启示

1. **partition key 设计比分片算法更重要**：热点往往来自 key 设计，不是算法。
2. **自适应容量/自动 split 是长期目标**：shalekv 先做手动/阈值 split，再考虑自适应。
3. **sort key 的思想**：shalekv 的 range 分片天然支持有序，不需要额外 sort key。
4. **全托管不是教学目标**：shalekv 要做的是可控、可观测、可验证的分片，而不是隐藏内部。
5. **计费/配额**：如果做多租户，按 shard/流量计费是后续方向。

---

## 6. 读文档入口

- AWS DynamoDB 文档：Partitions and data distribution、Adaptive capacity、Consistent reads；
- Dynamo 论文（SOSP'07）：一致性哈希、vector clock、hinted handoff（DynamoDB 与 Dynamo 不完全相同，读思想即可）。
