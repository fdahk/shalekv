# 02 LSM-Tree：顺序写与分层合并

> 本篇目标：读完能回答——① LSM 为什么能把随机写变成顺序写；② memtable、SSTable、compaction 各自在做什么；③ 写放大、读放大、空间放大怎么算、为什么不能同时最小；④ 什么场景该用 LSM，什么场景该换 B+ 树。
> 本篇是 shalekv 的主线路线；项目里的具体参数与验收线见 [02-存储内核设计](../../规划/02-存储内核设计.md)。

---

## 1. 大白话：把每天的账本叠起来，定期合并

LSM 的思路可以用记账类比：

- 每来一笔新账，不回头改旧账本，而是在最上面**新开一页**，按时间顺序往下记。
- 内存里维护一份「最近账目」的有序索引（memtable）；记满了，就把这叠纸**原样装订**成一个只读的小册子（SSTable），放到桌上。
- 小册子越堆越多，查一笔账要从最新的一本往前翻，很慢；于是后台定期把几本小册子**合并**成一本更大的，旧版本只保留最新的一条，删掉的记录真正丢掉。

对应到存储引擎：

- **WAL**：写账之前先在一本流水日志上记一笔，防止停电丢账。
- **MemTable**：内存里的有序表（通常是跳表），所有写入先到这里。
- **SSTable**：memtable 写满后刷成的**不可变、有序**磁盘文件。
- **Compaction**：后台把多个 SSTable 归并、去重、丢弃墓碑，控制层数与空间。

这套结构解决的是「磁盘随机写太慢」的问题：HDD 顺序写能到 100~200MB/s，随机写只有几百 IOPS；SSD 随机写虽然快，但随机写会带来更高的写放大和闪存磨损。LSM 把所有写入变成「追加 WAL + 内存表 + 顺序刷盘」，用后台合并的代价换前台写吞吐。

### 术语表

| 术语 | 大白话 |
|---|---|
| MemTable | 内存里的有序写缓冲；通常是跳表 |
| Immutable MemTable | 写满后冻结的 memtable，等待刷盘；期间只读 |
| SSTable | Sorted String Table，按 key 有序、不可变的磁盘文件 |
| L0 | 最上层 SSTable；文件之间 key 范围**可以重叠** |
| L1..Ln | 下层 SSTable；层内 key 范围**不重叠**，可以二分定位 |
| Compaction | 把多个 SSTable 归并成新文件，丢弃旧版本和墓碑 |
| 墓碑（tombstone） | 删除标记；删除是写一条「已删除」，不是立刻抹掉 |
| Bloom Filter | 概率判断「key 不在这个文件里」，减少无效磁盘读 |
| Manifest | 记录每层有哪些 SSTable、key 范围、版本变更的元数据文件 |
| 写放大 | 逻辑写 1 字节，实际写到磁盘多少字节 |
| 读放大 | 一次点查实际访问了多少个文件/页 |
| 空间放大 | 磁盘占用 ÷ 逻辑数据量 |

---

## 2. 结构：内存一层，磁盘多层

```mermaid
flowchart TD
    W["写入 Put / Delete"] --> WAL["WAL<br/>顺序追加 + CRC"]
    W --> MT["MemTable<br/>跳表, 有序"]
    MT -->|"达到阈值"| IMM["Immutable MemTable<br/>冻结, 只读"]
    IMM -->|"后台 flush"| L0["Level 0 SSTable<br/>文件间 key 可重叠"]
    L0 -->|"compaction"| L1["Level 1 SSTable<br/>层内 key 不重叠"]
    L1 -->|"compaction"| L2["Level 2 ..."]
    L2 --> LN["Level N"]
    L0 -.-> BF["Bloom Filter"]
    LN -.-> BC["Block Cache"]
    MAN["Manifest<br/>文件清单 + 版本"] -.-> L0
    MAN -.-> LN
```

四层结构，从快到慢：

1. **MemTable（内存）**：所有写入先落这里，按 key 有序。有序是必须的——刷盘后才能直接形成有序 SSTable，读的时候才能二分。
2. **Immutable MemTable（内存）**：memtable 写满后原子切换成只读，新的写入进新 memtable；后台把 immutable 刷成 L0 文件。切换期间读要同时查新旧两份。
3. **L0（磁盘）**：每个 memtable 刷成一个文件，文件之间 key 范围**可以重叠**——因为不同 memtable 的时间段不同，同一个 key 可能在多个文件里出现。读 L0 必须从新到旧逐个查。
4. **L1..Ln（磁盘）**：compaction 把 L0 和下层文件归并后，保证**层内 key 范围不重叠**。这样点查在每一层只需要二分定位一个候选文件。

L0 与 L1+ 的这个差异，是 LSM 读路径设计的核心：L0 用「文件数阈值」控制读放大，L1+ 用「层内有序」把每层候选文件数压到 1。

---

## 3. 写路径：先日志，再内存，最后刷盘

### 3.1 原子步骤

以 `SET user:1001 "Alice"` 为例：

1. 命令层把写操作编码成一条记录（key、value、操作类型、序列号）。
2. 追加到 WAL，记录带 CRC；按配置决定是否 `fsync`。
3. 插入 MemTable（跳表），同时分配一个递增的序列号（sequence number）。
4. 返回成功（如果配置为 WAL 落盘后返回）。
5. MemTable 达到阈值（LevelDB 约 4MB，RocksDB 默认 64MB），原子切换为 Immutable，新建 MemTable 和 WAL。
6. 后台线程把 Immutable 的内容按 key 顺序写成 L0 SSTable。
7. L0 文件数达到阈值（LevelDB/RocksDB 默认 4），触发 compaction，把 L0 文件与 L1 的重叠文件合并。
8. L1 超过容量目标，继续向 L2 合并；一路向下，直到最底层。
9. 文件变更写 Manifest；旧文件在没有读者后删除。

### 3.2 fsync 策略

WAL 什么时候刷盘，决定了「崩溃会丢多少」：

| 策略 | 行为 | 崩溃丢失 | 吞吐 |
|---|---|---|---|
| always | 每次写完都 `fsync` | 已返回的写不丢 | 最低，受限于 fsync 延迟 |
| group commit | 多个并发写合并成一次 `fsync` | 已返回的写不丢 | 高，批量摊薄 |
| OS | 只写页缓存，交给操作系统刷 | 掉电可能丢最后一批 | 最高 |

LSM 的写吞吐优势，只有在「不强制每次 fsync」或「group commit」时才能充分发挥；如果每次写都 `fsync`，瓶颈在磁盘的 fsync 延迟，和引擎结构关系不大。

### 3.3 为什么写入是顺序的

- WAL 是追加写，顺序 I/O。
- MemTable 在内存里，随机插入的成本是内存跳表操作（O(log n)），不是磁盘寻道。
- Immutable 刷 L0 是按 key 顺序写一整文件，顺序 I/O。
- Compaction 读多个有序文件、归并后顺序写新文件，还是顺序 I/O。

整个写路径没有「回到磁盘中间改一个字节」的操作，这是 LSM 相对 B+ 树最本质的差异。代价被推迟到后台 compaction 和读路径。

---

## 4. 读路径：从新到旧，逐层查找

### 4.1 原子步骤

以 `GET user:1001` 为例：

1. 查 MemTable；命中则返回。
2. 查 Immutable MemTable；命中则返回。
3. 查 L0：按文件从新到旧逐个查（因为 L0 文件 key 范围可能重叠）。
4. 查 L1..Ln：每层按 key 范围二分，定位**唯一**候选文件。
5. 对每个候选文件：
   - 先查 Bloom Filter：如果判定「不存在」，跳过，不读磁盘。
   - 查 Block Cache：索引块、数据块是否在内存。
   - 未命中则读磁盘：先读索引块定位数据块，再读数据块。
6. 找到第一个可见版本（按序列号和快照可见性），返回 value。
7. 如果第一个命中的是墓碑，返回 `nil`，不再往下找。

### 4.2 读放大从哪来

| 来源 | 影响 | 缓解 |
|---|---|---|
| 层数 L | 最坏每层查一个文件，L 层就是 L 次候选 | 控制层数、动态层级、增大每层容量 |
| L0 文件数 | L0 文件可重叠，必须逐个查 | 控制 L0 触发阈值、加快 compaction |
| Bloom 误判 | 误判导致无效磁盘读 | 调整 bits/key 与哈希函数个数 |
| Block Cache 未命中 | 每次读盘 | 增大缓存、优化淘汰策略 |
| 大 value | 单次读放大字节数 | 块大小调优、键值分离 |
| 范围扫描 | 要归并所有层的重叠文件 | 利用层内有序、迭代器归并、前缀 Bloom |

一个具体的量级：LevelDB 有 7 层，L0 触发阈值 4 个文件。一次点查最多检查 1（mem）+ 1（imm）+ 4（L0）+ 6（L1~L6）= **12 个位置**。Bloom 能把大部分位置变成一次内存位图查询，但「检查 12 个位置」的 CPU 和内存开销仍然存在。

### 4.3 序列号与 MVCC

LSM 的每个内部 key 通常是「user key + 序列号 + 类型」：

```text
internal_key = user_key + (sequence_number << 8 | type)
```

- 同一个 user key 的多个版本按序列号从大到小排列。
- 读时按快照的序列号过滤：只看到 `seq <= snapshot_seq` 的最新版本。
- compaction 只保留「最底层还需要」的版本；快照还需要的旧版本不能丢。

这也是 LSM 天然支持 MVCC 的原因：旧版本本来就在文件里，删除只是写墓碑，读时按序列号挑版本即可。

---

## 5. Compaction：LSM 的心脏

Compaction 做三件事：

1. **归并**：把多个有序文件合并成有序的新文件。
2. **去重**：同一个 key 的多个版本，只保留需要的。
3. **回收**：丢弃被覆盖的旧值、过期数据和可以删除的墓碑。

策略不同，三种放大的平衡点就不同。

### 5.1 Leveled compaction

```mermaid
flowchart LR
    L0["L0: 4 个文件<br/>key 范围可重叠"] -->|"合并"| L1["L1: 容量 10MB<br/>层内不重叠"]
    L1 -->|"超过容量"| L2["L2: 容量 100MB<br/>层内不重叠"]
    L2 -->|"超过容量"| L3["L3: 容量 1GB"]
```

规则：

- L1 起，每层容量是上一层的 `T` 倍（LevelDB 是 10 倍；RocksDB 的 `max_bytes_for_level_multiplier` 默认 10）。
- 某层超过容量，选一个文件，加上下一层**所有 key 范围重叠**的文件，归并后写到下一层。
- 输出文件达到目标大小就切新文件（LevelDB 2MB；RocksDB `target_file_size_base` 默认 64MB）。
- 墓碑只有在「最底层且下面没有更旧版本」时才能丢弃。

代价：数据每往下一层，都要和下一层的重叠文件重写一遍。层数越多、size ratio 越大，写放大越高。

### 5.2 Tiered / size-tiered compaction

- 每层维护多个「run」（一次合并的输出）。
- 当某层积累到 `T` 个大小相近的 run，就把它们合并成一个更大的 run。
- 数据在每个层只被合并一次，写放大低；但同一层有多个 run，读要查多个文件，读放大和空间放大高。

### 5.3 Hybrid 与 FIFO

- **Hybrid**：上层用 tiered（写密集、减少写放大），最底层用 leveled（读密集、控制读放大）。RocksDB 的 universal compaction 是偏 tiered 的风格。
- **FIFO**：按文件年龄淘汰，适合「只保留最近 N 天」的缓存/时序数据；不保证旧数据可读。

### 5.4 策略对比

| 策略 | 写放大（简化模型） | 读放大 | 空间放大 | 适用 |
|---|---|---|---|---|
| Leveled | ≈ `T × L`；T=10、L=3 约 30 倍 | 低：每层一个候选文件 | 低：稳态约 1.1~1.2 倍 | 读多写少、读延迟敏感 |
| Tiered | ≈ `L`；3 层约 3 倍 | 高：每层多个 run | 高：最多约 T 个 run | 写密集、可容忍读放大 |
| Hybrid | 介于两者之间 | 中 | 中 | 通用折中 |
| FIFO | 低 | 中 | 由保留策略决定 | 缓存、TTL 数据 |

表中的数字是**简化模型**，用来比较量级，不是实测值：

- Leveled 的 `T × L` 来自「每层数据在停留期间被下一层的合并重写约 T 次」；实际只合并重叠文件，且受热点、文件大小、动态层级影响，通常低于这个上界。
- Tiered 的 `L` 来自「每条记录每层只参与一次合并」；实际受 run 大小分布影响。
- 真实写放大必须用「物理写字节 ÷ 逻辑写字节」实测（待复核）。

---

## 6. 三种放大：为什么不能同时最小

### 6.1 定义与公式

| 放大 | 定义 | 主要来源 | 降低手段 | 代价 |
|---|---|---|---|---|
| 写放大 WA | 物理写字节 ÷ 逻辑写字节 | WAL、flush、compaction 重写 | tiered、减少层数、增大 size ratio | 读放大/空间放大上升 |
| 读放大 RA | 一次点查访问的文件/页数 | 层数、L0 文件数、Bloom 误判、缓存未命中 | leveled、Bloom、Block Cache、减少层数 | 写放大上升 |
| 空间放大 SA | 磁盘占用 ÷ 逻辑数据量 | 旧版本、墓碑、未合并的 run | 更频繁的 compaction、leveled | 写放大上升 |

三者是**耦合**的：

- 想降写放大 → 少合并、用 tiered → 读放大和空间放大上升。
- 想降读放大 → 多层 leveled、频繁合并 → 写放大上升。
- 想降空间放大 → 更积极 compaction、及时删墓碑 → 写放大上升。

不存在「三个都最小」的配置，只有「根据负载选一个主矛盾」。这就是 LSM 调参的本质。

### 6.2 一个具体算例

假设：

- 逻辑数据 100GB，value 1KB。
- size ratio `T = 10`，层数 `L = 3`（L1 1GB、L2 10GB、L3 100GB）。
- 每条记录只写一次，不考虑更新和删除。

Leveled 的简化写放大：

```text
每层在停留期间被重写约 T 次
WA ≈ T × L = 10 × 3 = 30
物理写 ≈ 100GB × 30 = 3TB
```

Tiered 的简化写放大：

```text
每条记录每层合并一次
WA ≈ L = 3
物理写 ≈ 100GB × 3 = 300GB
```

但 tiered 的读放大与空间放大更高：同一层可能有多个 run，点查要查多个文件；旧版本保留更久，磁盘占用更大。**这就是「用读换写」和「用写换读」的交换**。

### 6.3 Bloom Filter 的账

Bloom Filter 用少量内存换读放大：

- 10 bits/key、7 个哈希函数，误判率约 1%（`(1 - e^(-7/10))^7 ≈ 0.8%`）。
- 1 亿个 key 约占 `1 亿 × 10 bit ÷ 8 ≈ 125MB`。
- 误判率每降低一个数量级，内存大约要线性增加；不是「加得越多越划算」。

Bloom 只能回答「这个文件里**可能**有 / **一定没有**」，不能替代 Block Cache：命中 Bloom 后仍要读索引块和数据块。

---

## 7. 一个贯穿的请求

用同一组请求看 LSM 的行为：

```text
t1: SET user:1001 "Alice"       seq=100
t2: SET user:1001 "Alice-v2"    seq=101
t3: DEL user:1001               seq=102（墓碑）
t4: GET user:1001               → nil
t5: SCAN user:1000 user:2000    → 跳过 user:1001
```

写入阶段：

- 三条记录都先写 WAL，再进 memtable。
- memtable 里同一个 user key 有三个内部版本：`(user:1001, 102, tombstone)`、`(user:1001, 101, Alice-v2)`、`(user:1001, 100, Alice)`，按序列号从大到小排列。

刷盘后：

- L0 文件里包含这三个版本。
- `GET` 读 L0 最新的文件，第一个命中是 seq=102 的墓碑，直接返回 `nil`，不再往下找。
- `SCAN` 在归并迭代器里看到同一个 key 的多个版本，按可见性挑最新版本；最新是墓碑，跳过这个 key。

Compaction 后：

- 如果这个文件被合并到最底层，且下面没有更旧的版本，三个版本可以全部丢弃（墓碑也可以丢），磁盘空间真正释放。
- 如果还有快照需要 seq=100 的版本，旧版本必须保留，直到快照释放。

这个例子说明两个容易误解的点：

1. **删除不是「删数据」，是「写一条更晚的墓碑」**；磁盘上的旧值要等 compaction 才消失。
2. **读路径的第一个命中决定结果**；所以 L0 必须从新到旧查，层内必须按序列号排序。

---

## 8. 特点、边界与对比

### 8.1 一句话特点

**写吞吐高、范围查询强、天然支持 MVCC；代价是读放大、写放大、空间放大，以及 compaction 带来的尾延迟。**

### 8.2 什么时候不该用

| 场景 | 为什么不适合 | 更合适的路线 |
|---|---|---|
| 小数据集、读多写少、P99 要求极稳 | compaction 会争抢 I/O，尾延迟有毛刺 | B+ 树 / COW B+ 树 |
| 频繁覆盖同一批 key、空间预算紧 | 旧版本和墓碑占空间，compaction 跟不上就膨胀 | B+ 树 |
| value 很大（MB 级） | compaction 按字节重写，写放大不可接受 | LSM + 键值分离 |
| 只需要点查、不需要范围查询 | 多层查找和 compaction 都是浪费 | Bitcask |
| 写吞吐要求不高、团队不熟悉 compaction 调参 | 调参和故障定位成本高 | B+ 树 |

### 8.3 与 B+ 树、Bitcask 的对比

| 维度 | LSM-Tree | B+ 树 + WAL | Bitcask |
|---|---|---|---|
| 写路径 | 追加 WAL + memtable + 顺序刷盘 | 原地改页 + WAL | 追加数据文件 |
| 写吞吐 | 高 | 受随机页写限制 | 高 |
| 读路径 | mem + 多层 SST + Bloom | 树高次页访问 | 哈希 + 一次寻址 |
| 读延迟 | 有读放大，尾延迟受 compaction 影响 | 稳定 | 点查极快 |
| 范围查询 | 强 | 强 | 不支持 |
| 空间回收 | compaction 自动 | 重建/整理 | merge |
| MVCC | 天然支持（多版本 + 序列号） | 需要 undo/版本链 | 不支持 |
| 典型场景 | 写密集、大数据 | OLTP、读多写少 | 小 key 集、大 value |

---

## 9. 代表系统与应用场景

| 系统 | 语言/形态 | 特点 |
|---|---|---|
| LevelDB | C++ 嵌入式 | 最简 LSM 参考实现；memtable ≈4MB、L0 触发 4、L1 起每层 10 倍、输出文件 2MB、7 层 |
| RocksDB | C++ 嵌入式 | LevelDB 的工程化增强；leveled/universal/FIFO、rate limiter、write stall、BlobDB |
| Pebble | Go 嵌入式 | CockroachDB 的 Go LSM；强调与 RocksDB 的兼容和性能 |
| Badger | Go 嵌入式 | LSM + value log（WiscKey）；纯 Go、ACID SSI |
| TiKV | Rust 分布式 | 每个 Region 一个 RocksDB；Raft + MVCC + 分片 |
| HBase | Java 分布式 | HLog + MemStore + HFile；Region 分片 |
| Cassandra / ScyllaDB | Java / C++ 分布式 | LSM + 可调 compaction（STCS/LCS/TWCS） |
| Lucene / Elasticsearch | Java | 段合并（segment merge）本质上是 LSM 思路 |

典型场景：

- **写密集**：日志、时序、消息、点击流；写入吞吐优先于单次读延迟。
- **大数据集**：数据量远大于内存，LSM 的「内存只放 memtable + 缓存」比 B+ 树的「热页全驻留」更省内存。
- **需要范围扫描与 MVCC**：分布式 KV、宽表、搜索引擎倒排索引。
- **SSD 上的写优化**：顺序写减少随机写放大和闪存磨损（但要控制 compaction 的写放大）。

---

## 10. 踩坑：五个真实会发生的模式

### 坑一：写放大把 SSD 寿命吃光

**触发**：每天逻辑写入 100GB，leveled 写放大 30 倍。

**现象**：每天物理写入 3TB；一块 1TB、DWPD=1 的 SSD，理论寿命不到一年。

**根因**：compaction 反复重写数据，写放大远大于 1。

**修复**：换 tiered/universal 降低写放大；增大 size ratio、减少层数；冷数据归档；监控 `rocksdb.compaction.write.bytes` 与 SSD 的 `wear_leveling_count`。

### 坑二：compaction 抢 I/O，P99 尖刺

**触发**：白天写入高峰，compaction 线程和前台读写共享同一块盘。

**现象**：平均延迟正常，P99 周期性飙到几十毫秒甚至上百毫秒。

**根因**：compaction 是大块顺序读写，会占满磁盘带宽；前台请求排队。

**修复**：给 compaction 限速（rate limiter）；把 compaction 放到独立盘/独立 I/O 通道；增加 compaction 线程但限制并发；用 `SILK` 这类「提前调度」思路削峰。

### 坑三：L0 堆积触发 write stall

**触发**：写入速度超过 compaction 消化速度，L0 文件数持续上涨。

**现象**：写延迟突然从微秒级跳到毫秒级，甚至整个实例「卡住」；日志里出现 `Stalling writes`。

**根因**：L0 文件太多会抬高读放大，引擎主动限速/停写，等 compaction 追上。

**修复**：提高 compaction 吞吐（更多线程、更快盘）；调大 L0 触发阈值（用读放大换写平滑）；写入端限流；检查是否有大 value 或热点导致单个 compaction 任务过慢。

### 坑四：删除后磁盘不降

**触发**：批量删除大量 key，观察磁盘占用不降反升。

**现象**：逻辑数据少了一半，SST 文件总大小没变。

**根因**：删除写的是墓碑；墓碑要等 compaction 到达最底层、且没有更旧版本时才能丢。如果删除的 key 分散在很多层，compaction 需要很久。

**修复**：手动触发 compaction；检查是否有长快照阻止旧版本回收；用 `Scan` + 重写的方式做离线清理；监控墓碑数量和每层大小。

### 坑五：大 value 让 compaction 变成灾难

**触发**：value 平均 1MB，LSM 按字节 compaction。

**现象**：一次 compaction 读写几十 GB，P99 飙升，磁盘带宽打满。

**根因**：compaction 的重写成本与 value 大小成正比；key 很小但 value 很大时，绝大部分 I/O 花在搬运 value 上。

**修复**：键值分离（WiscKey/Badger/Titan），compaction 只搬 key + 指针；或者把大 value 放到对象存储，KV 里只存元数据。

---

## 11. 关键理解点

### ★ 关键理解点一：LSM 是「延迟付费」

写入时只做「追加 WAL + 内存插入 + 顺序刷盘」，很快；但 compaction 的写放大、读路径的多层查找、空间放大的旧版本，都是**以后才付的账**。B+ 树是「写入时付账」（页写放大、页分裂），LSM 是「后台付账」。选型本质上是选「在哪付账、付多少」。

### ★ 关键理解点二：三种放大互相制约

降写放大 → tiered → 读放大/空间放大上升；降读放大 → leveled/更多层 → 写放大上升；降空间放大 → 更积极 compaction → 写放大上升。**没有三个都小的配置**，只有「根据负载选主矛盾」。这也是为什么 RocksDB 有几十个 compaction 参数——它在让你选把哪一项放大压下去。

### ★ 关键理解点三：L0 可重叠、L1+ 不重叠，是读路径的关键

如果所有层都允许重叠，点查要查所有文件，读放大不可控；如果 L0 也不允许重叠，memtable 刷盘就要和下层合并，写路径变慢。LSM 的选择是：**L0 用文件数阈值控制读放大，L1+ 用层内有序把每层候选压到 1 个**。理解这一点，才能理解「为什么 L0 触发阈值和 compaction 速度决定读延迟」。

### ★ 关键理解点四：删除是写，不是删

`DEL` 写墓碑，`GET` 看到墓碑返回 `nil`，但磁盘上的旧值还在；只有 compaction 确认「下面没有更旧版本、没有快照需要」时，才能物理删除。**「删了数据磁盘不降」不是 bug，是 LSM 的正常行为**。

### 反向与边界

- **什么情况下 LSM 会不工作**：compaction 跟不上写入（write stall）、墓碑/旧版本堆积（空间放大）、大 value（写放大）、读多写少且要求稳定 P99（compaction 毛刺）。
- **它防不住什么**：防不住写放大，防不住读放大，防不住后台任务对前台延迟的干扰；这些只能缓解，不能消除。
- **对比性理解**：LSM 和 B+ 树都支持范围查询、都可能有写放大，关键区别是「顺序追加 + 后台合并」还是「原地改页 + WAL」；前者写吞吐高但尾延迟有毛刺，后者读延迟稳但写吞吐受随机页写限制。

---

## 12. 自检

### 概念题（不查资料能答上来才算过）

1. 为什么 MemTable 必须是有序结构？用哈希表行不行？
2. 为什么 L0 文件允许 key 范围重叠，L1 及以下不允许？
3. 一次点查最多会检查哪些位置？Bloom Filter 在其中起什么作用？
4. 墓碑什么时候才能被物理删除？删早了会怎样？
5. Leveled 和 tiered 的写放大、读放大、空间放大各自怎么权衡？
6. 为什么 LSM 天然支持 MVCC？序列号在读写路径里怎么用？

### 手撕题

1. 逻辑数据 100GB，T=10，L=3，按简化模型估算 leveled 和 tiered 的物理写入量；说明两者的读放大差异。
2. 1 亿个 key，Bloom Filter 用 10 bits/key，估算内存占用；如果误判率要降到 0.1%，内存大概怎么变？
3. 画出 `SET k v1`、`SET k v2`、`DEL k` 三条写入在 memtable、L0、compaction 后的版本变化；说明 `GET k` 和 `SCAN` 分别看到什么。
4. LevelDB 配置：L0 触发 4 个文件、7 层、每层 10 倍。一次点查最多检查多少个位置？如果 L0 堆积到 20 个文件呢？

### 通关标准

- 能用自己的话解释「LSM 为什么写快、读慢、空间会膨胀」，并给出至少一个不适用的场景。
- 能画出一次写入从 WAL 到 memtable 到 L0 到 compaction 的完整路径。
- 能根据 T、L、数据量估算三种放大的量级，并说明估算的边界。

---

## 13. 来源与待复核

- LSM-Tree 原始论文：O'Neil et al., *The Log-Structured Merge-Tree (LSM-Tree)*, Acta Informatica, 1996。
- LevelDB 实现说明：<https://github.com/google/leveldb/blob/main/doc/impl.md>（memtable ≈4MB、L0 触发 4、L1 起每层 10 倍、输出文件 2MB、L0 可重叠）；`kNumLevels = 7` 来自 LevelDB 源码，文档未直接写出。
- RocksDB Compaction Wiki：<https://github.com/facebook/rocksdb/wiki/Compaction>（leveled/universal/FIFO；`write_buffer_size` 64MB、`level0_file_num_compaction_trigger` 4、`max_bytes_for_level_base` 256MB、`max_bytes_for_level_multiplier` 10、`target_file_size_base` 64MB 为常见默认值，随版本变化）。
- RocksDB Tuning Guide：<https://github.com/facebook/rocksdb/wiki/RocksDB-Tuning-Guide>（write stall、rate limiter、level 容量）。
- Badger README：<https://github.com/dgraph-io/badger>（LSM + value log）。
- WiscKey：Lu et al., FAST'16。
- SILK：Balakrishnan et al., *SILK: Preventing Latency Spikes in Log-Structured Merge Key-Value Stores*, ATC'19。
- Monkey / Dostoevsky：Niv Dayan 等人的 LSM 优化论文，用于理解三种放大的理论权衡。
- 文中的 `T × L`、`L`、空间放大倍数都是简化模型；真实值需按负载、文件大小、热点分布实测（待复核）。
