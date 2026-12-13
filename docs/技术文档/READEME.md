# shalekv 学习资源清单

> 用途：为 `docs/项目方案/` 中的每个设计决策提供第一手输入。清单按**「项目下一步要动手哪一块」**排序，不按学科分类。
> 原则：一条资源必须绑定项目里的一个具体问题（对应 02/03/06 的小节）；读不懂就跳过评估章节，只取设计思想。

---

## 技术分析文档索引（2026-12）

| 目录 | 文档 | 回答什么问题 |
|---|---|---|
| [分片](分片/README.md) | 分片：业界方案逐篇分析 | 00 总览 + TiKV / CockroachDB / HBase / Cassandra / Redis Cluster / DynamoDB 各一篇 |
| [路由](路由/README.md) | 路由：业界方案逐篇分析 | 00 总览 + TiKV / CockroachDB / HBase / Cassandra / Redis Cluster / MongoDB 各一篇 |
| [Raft](Raft/README.md) | Raft：业界实现逐篇分析 | 00 总览 + etcd-io/raft / hashicorp/raft / raft-rs / CockroachDB / Dragonboat 各一篇 |
| [WAL](WAL/README.md) | WAL：业界实现逐篇分析 | 00 总览 + RocksDB / etcd / raft-engine / PostgreSQL / SQLite 各一篇 |
| [RESP-KV-API](RESP-KV-API/README.md) | RESP / KV API：业界实现逐篇分析 | 00 总览 + Redis / Valkey / KeyDB / Dragonfly / Garnet / Twemproxy+Codis 各一篇 |

> `存储引擎/` 是单机存储结构路线；本索引是分布式层（分片/路由/Raft）、持久化层（WAL）与协议层（RESP）的技术选型分析。

---

## 0. 三档优先级与读法

| 档 | 含义 | 用法 |
|---|---|---|
| **P0** | 动手前必读，不读会写错 | 对应里程碑开始前精读 |
| **P1** | 里程碑期间对照读 | 带着问题查指定章节，不通读 |
| **P2** | 深水/加分项 | 不阻塞主线，写「为什么选 A 不选 B」时再读 |

**论文读法**：摘要 → 结论 → 图 → 设计 → 评估。第一遍控制在 40 分钟内，读完写三句话：解决什么问题、核心机制、代价是什么。
**源码读法**：只读与当前里程碑相关的模块，读完写一段「如果我来实现，会怎么做、会踩哪个坑」。

---

## 1. 阅读路线（对齐 07 里程碑）

```mermaid
flowchart TD
    M1A["M1a 最简 LSM<br/>2026.12.08"] --> R1["P0：DDIA 第3章<br/>LSM 1996 论文<br/>leveldb-handbook<br/>OSDI'14 崩溃一致性"]
    M1B["M1b 完整 LSM<br/>2026.12.22"] --> R2["P0：RocksDB Wiki Compaction<br/>P1：SILK / Monkey / Dostoevsky<br/>Badger + WiscKey"]
    M2["M2 并发 + GC<br/>2027.01.22"] --> R3["P0：The Tail at Scale<br/>Gil Tene 延迟测量<br/>Go GC Guide + pprof<br/>P1：Go 语言原本"]
    RAFT0["Raft 理论 + 最小实现<br/>2027.01.11 起并行"] --> R4["P0：Raft 论文 + 可视化 + 6.824 Lab2<br/>P1：Ongaro 博士论文<br/>Raft Refloated"]
    M3["M3 Raft 完整 + 故障注入"] --> R5["P1：etcd-io/raft 源码<br/>Porcupine / Jepsen<br/>P2：hashicorp/raft"]
    M4["M4 分片 + TTL + K8s"] --> R6["P1：Dynamo 论文<br/>TiKV Deep Dive<br/>P2：Bigtable"]
    R1 --> M1B
    R2 --> M2
    R3 --> RAFT0
    R4 --> M3
    R5 --> M4
```

---

## 2. 总纲：先建立地图（P0，一周内读完）

| 资源 | 优先级 | 读法 | 回答项目里的什么问题 |
|---|---|---|---|
| **《数据密集型应用系统设计》**（Kleppmann, DDIA）<br/>https://dataintensive.net/ | P0 | 第 3 章「存储与检索」精读；第 5 章（复制）、第 6 章（分区）、第 8 章（分布式麻烦）、第 9 章（一致性与共识）通读；其余略 | 02/03 里大半「为什么」的直觉来源：三种放大、复制模型、分区、线性一致 |
| **CMU 15-445 Database Systems**（Andy Pavlo）<br/>https://15445.courses.cs.cmu.edu/ | P1 | 只看 storage / 索引 / B+ 树 / 恢复几讲的视频与 slides，Lab 不做 | 与 bbolt（B+ 树）对照时，能讲清页分裂、缓冲池、WAL 与 ARIES 的区别 |
| **LSM-based Storage Techniques: A Survey**（Luo & Carey, VLDBJ 2020） | P1 | 通读一遍，当作 02 文档的「外部校验清单」 | compaction 策略分类、三种放大、开放问题——用来检查自己的设计有没有漏项 |

---

## 3. LSM 存储内核（M1a / M1b）

| 资源 | 优先级 | 读法 | 回答什么 |
|---|---|---|---|
| **The Log-Structured Merge-Tree (LSM-Tree)**（O'Neil, 1996, Acta Informatica） | P0 | 精读，全文不长。注意它是 C0/C1 两级简化模型，与 leveled 多层的差别要自己想清楚 | 为什么顺序写能换来高吞吐；merge 的本质 |
| **Bigtable**（OSDI 2006）<br/>只读 SSTable 与 Locality 两节 | P1 | 30 分钟，只抓 SSTable 布局（data block / index / footer）与「不可变」的原因 | 02 §3.3 的 SSTable 布局出处 |
| **leveldb-handbook**（中文源码导读）<br/>https://github.com/rjl493456442/leveldb-handbook | P0 | 通读；再对照源码 `db/version_set.cc`、`db/db_impl.cc`、`table/block_builder.cc` | MemTable / Immutable / L0 重叠 / compaction 触发与文件挑选 |
| **LevelDB 源码**<br/>https://github.com/google/leveldb | P0 | 只读上面 handbook 指到的 4~5 个文件，不做移植 | 最小 LSM 的正确形态；M1a 的结构基线 |
| **RocksDB Wiki**：Compaction / RocksDB-Tuning-Guide / Write-Stalls<br/>https://github.com/facebook/rocksdb/wiki | P0 | 只读 Compaction 与 Tuning 两页 | leveled vs universal、层容量系数、rate limiter、write stall——02 §6 的工程细节 |
| **Pebble**（CockroachDB 的 Go LSM）<br/>https://github.com/cockroachdb/pebble | P1 | 看 `docs/` 目录（尤其与 RocksDB 的差异说明）与 compaction 相关包 | 同语言的第二个实现：Go 里怎么写迭代器、块缓存、后台调度，M2 结构参考 |
| **Badger** + **WiscKey**（FAST'16） | P1 | Badger README 的设计章节 + WiscKey 的价值分离部分 | 大 value 场景为什么做 KV 分离，写放大怎么降（02 §5.2） |
| **SILK: Preventing Latency Spikes in LSM Stores**（ATC'19） | P1 | 只读动机与实验图 | compaction 为什么造成 P99 尖刺、怎么缓解——正对 02 §6.4 与 06 的延迟实验 |
| **Monkey**（SIGMOD'17）/ **Dostoevsky**（SIGMOD'18） | P2 | 只读模型与结论，不啃证明 | Bloom 内存分配、merge 策略的时空权衡；写「为什么 leveled」的理论依据 |
| **rosedb + 《从零实现 KV 存储》教程**<br/>https://github.com/rosedblabs/rosedb | P1 | 跟着教程过一遍 Bitcask 路线，不抄代码 | 中文、Go、分步实现 WAL/索引/merge；Bitcask 对照的落地参考 |
| **Bitcask 论文**（Basho, 2010） | P2 | 30 分钟读完 | 只用来说清「哈希索引 vs LSM」的取舍 |
| **bbolt 设计说明 + Are You Sure You Want to Use MMAP in Your DBMS?**（CIDR'22） | P2 | 各 20 分钟 | B+ 树对照组、mmap 的崩溃一致性风险——写「为什么不用 bbolt 路线」时的弹药 |

---

## 4. 崩溃一致性（M1a 前必读）

| 资源 | 优先级 | 读法 | 回答什么 |
|---|---|---|---|
| **All File Systems Are Not Created Equal**（OSDI'14） | P0 | 只读前 6 页 + 结论：fsync 顺序、目录项持久化、rename 原子性 | 02 §4.3 WAL 记录的落盘顺序与恢复截断逻辑，直接照着写 |
| **Jepsen 的 etcd 分析**<br/>https://jepsen.io/analyses | P1 | 只读「结果与失败模式」表格 | 真实系统在 kill / 分区下会怎么错——补充 03 §7.1 的故障场景清单 |
| **FoundationDB 确定性模拟测试**（Will Wilson, Strange Loop 2014，搜标题） | P2 | 看演讲，不读代码 | 故障注入如何做到可复现；M3 混沌实验的方法论来源 |

---

## 5. Raft 与线性一致性（Raft 阶段必读）

| 资源 | 优先级 | 读法 | 回答什么 |
|---|---|---|---|
| **Raft 论文**（ATC'14）<br/>https://raft.github.io/raft.pdf | P0 | 18 页，读两遍：第一遍 §5 机制，第二遍对照 Figure 2 与 §5.4（尤其 §5.4.1 选举限制、§5.4.2 提交限制） | 选举安全的两条规则、Figure 8 到底在防什么 |
| **Raft 中文翻译**<br/>https://github.com/maemual/raft-zh_cn | P0 | 与英文对照读 §5.4 与 §7 | 中文语境下准确表述，便于写进 03 文档 |
| **Raft 可视化 + Raft Scope（TLA+）**<br/>https://raft.github.io/ | P0 | 先玩可视化建立直觉，再看 TLA+ 规格的几条不变式 | 用不变式语言描述 03 §3 的 4 条核心不变式 |
| **Ongaro 博士论文《Consensus: Bridging Theory and Practice》**<br/>https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf | P0 | 只读四块：集群成员变更、日志压缩（快照）、客户端交互（线性一致读 / ReadIndex）、实现经验 | 论文没讲清的部分全在这里：03 §4.4 线性一致读、§4.5 快照、§4.6 成员变更 |
| **Raft Refloated**（SIGOPS OSR 2015） | P1 | 只读「已知歧义与 bug」清单 | 直接转成 03 §7.1 的测试用例表，防止实现踩同一批坑 |
| **MIT 6.824 / 6.5840 Lab2（Raft）**<br/>https://pdos.csail.mit.edu/6.824/ | P0 | 只做 Lab2（2A/2B/2C），讲义看 lecture notes，不抄实现 | 做完能过它的测试，说明选举边界 / 日志回退 / 提交语义处理正确 |
| **etcd-io/raft 源码**<br/>https://github.com/etcd-io/raft | P1 | 只读 `raft.go` 状态机 switch、`log.go`、`read_only.go`、`confchange/`；重点看 leader 当选后提交空日志的处理 | ReadIndex 的工程实现、成员变更落地方式（03 §4.4/4.6） |
| **hashicorp/raft**<br/>https://github.com/hashicorp/raft | P2 | 看 FSM / Transport / 快照接口的封装 | 第二实现对照：工程分层怎么写 |
| **Paxos vs Raft**（Kleppmann, NetSys 2020，arXiv:2004.05074） | P2 | 只读结论 | 被问「为什么不用 Paxos」时能答到点子上 |
| **线性一致性定义**：Herlihy & Wing（1990）+ **Jepsen 一致性模型图**（https://jepsen.io/consistency）+ Bailis《Strong consistency models》 | P1 | 只读定义与那张模型谱系图 | 03 §4.4「线性一致读」的语义基础，以及「最终一致为什么不能验证」 |
| **Porcupine**（Go 线性一致检查器）<br/>https://github.com/anishathalye/porcupine | P1 | 接进测试：把并发操作历史喂进去判定 | 03 验收「数据一致性 100%」的现成判定工具，比手写校验可靠 |
| **The Log**（Jay Kreps, 2013，搜标题） | P2 | 读一遍，30 分钟 | 复制状态机与「日志即系统」的世界观，写 03 开头的素材 |

---

## 6. 协议与网络层（M1a 第一周就要用）

| 资源 | 优先级 | 读法 | 回答什么 |
|---|---|---|---|
| **RESP 协议规范**<br/>https://redis.io/docs/latest/develop/reference/protocol-spec/ | P0 | 1 小时读完，只实现 RESP2 的子集 | M1a 的协议解析；`redis-cli` 直连验收 |
| **《Redis 设计与实现》**（黄健宏）<br/>http://redisbook.com/ | P1 | 只读：SDS、跳表、事件循环、过期键 | 02 跳表实现、01 网络层模型、TTL 语义 |
| **Go's work-stealing scheduler**（rakyll）+ **《Go 语言原本》**<br/>https://github.com/changkun/go-under-the-hood | P1 | GMP 与 netpoll 两章 | 「一连接一 goroutine」还是 event loop？网络层动手前先判断清楚 |

---

## 7. 性能测量与 Go 运行时（M2 前）

| 资源 | 优先级 | 读法 | 回答什么 |
|---|---|---|---|
| **The Tail at Scale**（Dean & Barroso, CACM 2013） | P0 | 通读 | 为什么 P99/P999 才是主要矛盾、尾延迟放大从哪来——06 全篇的立论基础 |
| **How NOT to Measure Latency**（Gil Tene，搜演讲） | P0 | 看完演讲 | coordinated omission、平均值陷阱；不做这一步，你的 P99 是假的 |
| **HdrHistogram**<br/>https://github.com/HdrHistogram/HdrHistogram | P1 | 压测客户端直接用 | 高精度分位统计，避免直方图误差 |
| **YCSB**（SoCC 2010）<br/>https://github.com/brianfrankcooper/YCSB | P1 | 读论文的负载模型与报告口径，工具选参考 | uniform / Zipf、读写比怎么定义——06 §压测的标准口径 |
| **Go GC Guide**（https://go.dev/doc/gc-guide）+ **Diagnostics**（https://go.dev/doc/diagnostics）+ pprof | P0 | GC Guide 通读，pprof 学会 alloc / cpu / trace 三类 | 02 §7.3 四组 GC 实验的方法论；证明「sync.Pool 有用」而不是感觉有用 |
| **《Go 语言原本》**（changkun） | P1 | 内存分配器、GC、逃逸分析三章 | 解释分配次数、逃逸、堆增长与 P99 毛刺的关系 |
| **Systems Performance**（Brendan Gregg） | P2 | 只读 USE 方法一章 | 压测报告里区分「引擎慢」还是「磁盘 IO 饱和」 |

---

## 8. 架构视野（P2 起步，读结论即可）

| 资源 | 优先级 | 读法 | 回答什么 |
|---|---|---|---|
| **TiKV Deep Dive**（https://tikv.org/deep-dive/）+ **PingCAP Talent Plan**（https://github.com/pingcap/talent-plan） | P1 | Deep Dive 通读；Talent Plan 只读课程大纲，不做 Lab | Region / Multi-Raft / PD 四大职责——03 §6.4 的认知层 |
| **Dynamo**（SOSP'07） | P1 | 只读分区与一致性哈希部分 | 一致性哈希的原始动机；M4 分片设计对照 |
| **Bigtable**（OSDI'06） | P2 | 只读 Tablet 与 Locality | 分片与存储引擎如何配合（Region 思想的源头） |
| **CockroachDB / Pebble 文档** | P2 | 按需查 | 生产级 LSM 的工程实践，用于检验自己的设计是否离谱 |

---

## 9. 明确不读（防跑偏，主线不做）

- Paxos 推导与正确性证明（除 Kleppmann 的对比文）、Spanner、Percolator、分布式事务；
- CXL / 新硬件、向量检索、KV Cache 等 09 文档里的前沿方向——只在需要写「相关方向」段落时检索摘要，不精读；
- 生产级运维（Operator、完整监控栈）——M4 只要 StatefulSet + Headless 最小闭环。

**理由**：07 的风险表已经把「范围蔓延」列为一级风险；这些题目项目里只做「认知层」，投入产出比不如把 LSM/Raft 读透。

---

## 10. 按问题速查

| 你要回答的问题 | 去哪找 |
|---|---|
| WAL 该 fsync 几次、顺序怎么定 | All File Systems Are Not Created Equal（OSDI'14） |
| 写放大怎么算、能压到多少 | LSM'96 + Monkey/Dostoevsky + RocksDB Tuning Guide |
| L0 为什么允许重叠、L1 为什么不允许 | leveldb-handbook + RocksDB Compaction Wiki |
| compaction 毛刺怎么测、怎么限速 | SILK（ATC'19）+ RocksDB Rate Limiter |
| 墓碑什么时候能安全删除 | RocksDB Compaction Wiki + 02 §6.3 |
| 选举安全靠哪两条规则 | Raft 论文 §5.4.1（选举限制） |
| Figure 8 到底在防什么 | Raft 论文 §5.4.2 + Raft Refloated |
| 新 Leader 为什么要先提交一条空日志 | Ongaro 论文实现章节 + etcd-io/raft `raft.go` |
| ReadIndex vs Lease Read 怎么取舍 | Ongaro 论文「客户端交互」章 + `read_only.go` |
| 成员变更为什么一次只加一个 | Ongaro 论文「成员变更」章 |
| 怎么让机器判定线性一致 | Porcupine（Go）+ Jepsen 分析报告 |
| 我的 P99 测得对吗 | Gil Tene《How NOT to Measure Latency》 |
