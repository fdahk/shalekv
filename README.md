# shalekv

> **an LSM-based distributed KV engine, layered like shale** —— 一个基于自研 LSM-Tree 存储内核与 Raft 共识协议、兼容 Redis RESP 协议的分布式 KV 引擎。

---

## 这是什么

shalekv 是一个**教学级自研存储引擎项目**:对外长得像 Redis(可用 `redis-cli` 直接操作),对内是自研的 LSM-Tree 存储内核 + Raft 复制,之上叠加基于自研引擎的业务应用(秒杀/排行榜/分布式锁)。

- **不是** SQL 数据库、不是生产级产品、不是 Redis/etcd 的替代品;
- **是** 对「分布式 KV 引擎内核」的完整自研实践:每一个机制(写放大、崩溃恢复、选主、compaction)都有实测数据,而非"能跑即止"。

名字来源:LSM-Tree 的 SSTable 分层叠加、compaction 层层压实——如同页岩(shale)的层理结构。

## 架构

```mermaid
flowchart TD
    CLIENT["客户端<br/>redis-cli / load generator"] -->|RESP| NET["网络层<br/>事件循环/连接管理"]
    NET --> CMD["命令解析<br/>SET/GET/DEL/EXPIRE"]
    CMD --> ENG["引擎核心"]
    subgraph ENG["引擎核心(自研)"]
        MT["MemTable(跳表)"] --> IMM["不可变MemTable"]
        IMM --> SST["SSTable 分层<br/>Level 0..N"]
        WAL["WAL<br/>fsync策略"] --> MT
        BF["Bloom Filter"] --> SST
        CC["并发控制<br/>锁粒度/group commit"]
    end
    ENG --> DISK["磁盘文件"]
    subgraph APP["业务应用层"]
        SEC["秒杀:CAS预扣+令牌桶限流"]
        LOCK["租约式分布式锁"]
    end
    subgraph EXP["实验系统"]
        BENCH["压测对比 vs BadgerDB/bbolt/Redis"]
        CHAOS["混沌测试(杀节点/分区)"]
    end
    SEC --> ENG
    LOCK --> ENG
    ENG --> CHAOS
    ENG --> BENCH
```

## 目录结构

代码按 [`docs/项目方案/01-项目定位与总体架构.md`](docs/项目方案/01-项目定位与总体架构.md) 的分层组织;尚未到对应里程碑的模块以**可编译的占位包**存在,只声明边界与 `ErrNotImplemented`,不提供「看起来能用」的实现。

```text
cmd/shalekv/          主程序:引擎 CLI/REPL + RESP serve 子命令
cmd/shalekv-bench/    自研压测入口
internal/
  resp/               接入层:RESP 编解码(已可用,M1a)
  server/             接入层:监听/连接/命令分发/优雅关闭(已可用,M1a)
  command/            命令层:PING/SET/GET/DEL/EXISTS/EXPIRE/TTL/CAS(已可用,M1a)
  storage/            存储内核门面:Open/Options/错误/统计(已可用)
    lsm/              LSM 引擎:WAL/MemTable/SSTable/compaction/Bloom/块缓存
  raft/               分布式层:Raft 持久化/选举/复制/快照/TCP/单步成员变更(已可用);联合共识待补
  raftkv/             Raft-backed KV:Put/Delete/线性读屏障(已可用,M3)
  shard/              分片路由:一致性哈希(占位,M4)
  app/                应用层:seckill/rank/lock/syncer/dfs(占位,M2.5+)
bench/                loadgen/compare/amplification + 原始数据 + 报告
chaos/                故障注入 runner 与实验记录(占位,M3)
deploy/               Docker / K8s 部署(占位,M4)
scripts/              本地实验脚本(crash-test.sh 已可用)
docs/                 规划、技术文档与方向分析
```

依赖方向:`server -> command -> storage`;`raft`/`shard`/`app` 只依赖 `storage` 的能力面,不直接依赖 `internal/storage/lsm`。

## 特性

- **自研存储内核**:最简 LSM → 完整 LSM(分层 compaction、Bloom Filter、块缓存)——全部手写,不引现成引擎;Bitcask 仅作概念对照,不设实现里程碑;
- **自研 Raft 共识**:选举、日志复制、快照/日志压缩、TCP transport、读屏障、单步成员增删已可用;联合共识/learner 待补;
- **Redis RESP 协议兼容**(核心子集):自研 RESP2 编解码 + TCP 服务,PING/SET/GET/DEL/EXISTS/EXPIRE/TTL/CAS 可经 `redis-cli` 或任意 RESP 客户端直接操作;
- **量化验证体系**:每个里程碑产出压测报告 / 对比报告 / 故障注入报告——「能跑」不算完成;
- **业务应用层**:基于自研引擎的秒杀(CAS 预扣 + 限流)与租约式分布式锁,证明引擎能力能落地;
- **云原生部署**(规划中):K8s StatefulSet + Headless Service 部署成真实网络集群。

## 技术对标

| 层 | 对标 |
|---|---|
| 路线主对标 | TiKV(Raft + LSM + 分片)的教学级简化版 |
| 单机引擎主对标 | BadgerDB(同语言 LSM,压测对比最公平) |
| 分层对照 | etcd(Raft 层参考实现)/ bbolt(B+树对照组)/ Redis(接口兼容对象) |

## 量化验证体系(核心纪律)

> 项目的验收标准不是"能跑",是"有数据"。

- **压测**:QPS/P50/P99/P999,均匀 + Zipf 负载;
- **对比**:BadgerDB(同语言 LSM)、bbolt(B+树)、Redis(协议对象),同负载同条件;
- **故障注入**:50 次随机 kill -9/分区,数据一致性 100% 校验;
- **GC 实验**:GOGC/sync.Pool/arena 对 P99 毛刺的影响;
- 每份报告含:环境记录 + 单一变量声明 + 原始数据 + 诚实结论(允许"我方落后",必须定位原因)。

> 当前状态:单机 LSM 引擎、RESP 服务与 Raft-backed KV 已落地(WAL / MemTable / SSTable / 分层 compaction / Bloom / 块缓存 / 崩溃恢复 / 快照 / TTL / CAS;Raft 持久化/选举/复制/快照压缩/TCP transport/读屏障)。M1/M2 报告见 [`bench/reports/`](bench/reports/README.md),M3 Raft 见 [`Raft 持久化`](bench/reports/M3-20261213-raft-storage.md)、[`Raft 核心`](bench/reports/M3-20261213-raft-core.md)、[`Raft-backed KV`](bench/reports/M3-20261213-raftkv.md)、[`线性读`](bench/reports/M3-20261213-linearizable-read.md)、[`TCP transport`](bench/reports/M3-20261213-tcp-transport.md)、[`快照`](bench/reports/M3-20261213-raft-snapshot.md);成员变更/分片/chaos 仍待补。

## 里程碑

| 里程碑 | 内容 | 状态 |
|---|---|---|
| M1a | 最简 LSM + RESP + 首份压测报告 | 引擎 + RESP + loadgen + 基线/对比(bbolt/Badger)报告完成;Redis 对比待补 |
| M1b | 完整 LSM(compaction/Bloom/块缓存) | 可观测性完成(读/写放大/停顿);group commit/并发调优待补 |
| M2 | 并发优化 + GC 实验报告 | group commit 完成(7.18×);对象池/GC/并发扩展待补 |
| M2.5 | 业务应用模块(秒杀/排行榜/分布式锁) | 计划中 |
| M3 | Raft 完整实现 + 故障注入 | 持久化/选举/复制/快照/TCP/KV/单步成员变更已落地;联合共识/网络分区 chaos 待补 |
| M4 | 分片 + TTL + K8s 部署 | 计划中 |

## 技术文档

完整文档见 [`docs/项目方案/`](docs/项目方案/README.md):

| 文档 | 内容 |
|---|---|
| [总览与索引](docs/项目方案/README.md) | 一页速览、八条核心技术决策、阅读路径 |
| [01-项目定位与总体架构](docs/项目方案/01-项目定位与总体架构.md) | 定位边界、分层架构、请求链路、部署形态 |
| [02-存储内核设计](docs/项目方案/02-存储内核设计.md) | LSM、WAL、SSTable、compaction、崩溃恢复、GC |
| [03-分布式一致性设计](docs/项目方案/03-分布式一致性设计.md) | Raft、快照、成员变更、分片、故障注入 |
| [04-应用层与部署设计](docs/项目方案/04-应用层与部署设计.md) | 秒杀/排行榜/锁、同步引擎、mini-DFS、K8s |
| [05-技术选型与业界对标](docs/项目方案/05-技术选型与业界对标.md) | 选型论证、etcd/Badger/TiKV 对比、术语、设计决策 |
| [06-量化验证与实验设计](docs/项目方案/06-量化验证与实验设计.md) | 压测/对比/故障注入/GC/应用实验 |
| [07-实施计划与风险控制](docs/项目方案/07-实施计划与风险控制.md) | 阶段划分、里程碑依赖、风险对策、DoD |
| [08-技术能力与项目落点](docs/项目方案/08-技术能力与项目落点.md) | 并发/锁/Go 调优/性能/存储/网络/分布式/高可用/扩展/业务/工程化 |
| [09-前沿分布式研究方向](docs/项目方案/09-前沿分布式研究方向.md) | 向量检索存储、KV Cache、CXL、DST、共识、流式、持久化执行等前沿方向对比 |
| [方向分析](docs/方向分析/README.md) | 十个候选方向的逐篇分析：崩溃语义可验证化、可验证删除、向量索引可靠性、故障爆炸半径、反事实崩溃分析、地理共识、CXL、Agent 记忆、Local-first、KV Cache |
| [分布式项目类型分析](docs/方向分析/分布式技术应用场景/README.md) | 先把分布式拆成存储、计算、协调、消息、调度、同步等类型，再选项目与切口 |
| [存储引擎技术路线](docs/技术文档/存储引擎/README.md) | 五条路线的原理、对比、选型与分布式接入 |
| [分布式层技术选型](docs/技术文档/READEME.md) | 分片、路由、Raft、WAL、RESP KV API 的业界实现、取舍与 shalekv 落地方案 |
| [开发问题与踩坑记录](docs/开发记录/问题与踩坑记录.md) | 已修复 bug、未解决风险、未验证边界与注释约定 |

## 快速开始

```bash
git clone https://github.com/<your-name>/shalekv.git
cd shalekv

# 构建
go build -o shalekv ./cmd/shalekv
go build -o shalekv-bench ./cmd/shalekv-bench

# 启动 RESP 服务（另开终端用 redis-cli 或任意 RESP 客户端）
./shalekv -dir ./data -addr 127.0.0.1:6379 serve
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
redis-cli -p 6379 TTL hello

# 引擎 CLI 一次性命令
./shalekv -dir ./data put hello world
./shalekv -dir ./data get hello
./shalekv -dir ./data scan
# 引擎统计：读写放大、Bloom/缓存命中、flush/compaction 停顿、写 stall
./shalekv -dir ./data stats

# 交互式 shell（put/get/del/scan/cas/putttl/flush/compact/stats）
./shalekv -dir ./data

# 压测（需服务已启动）
./shalekv-bench -addr 127.0.0.1:6379 -keys 100000 -concurrency 16 -duration 5s -read-ratio 0.5

# 嵌入式引擎对比（独立 module，对照组 bbolt/Badger）
cd bench/compare && go run . -keys 100000 -ops 100000 -sync-ops 3000 -sync both -json

# 读/写放大与维护停顿（直接调用引擎）
go run ./bench/amplification -keys 100000 -value-size 16 -gets 1000 -memtable-mb 1 -flush -compact

# 三节点 Raft RESP 集群（每个节点一个终端；下面以 node1 为例）
./shalekv -dir ./data/n1 -addr 127.0.0.1:7501 \
  -raft-id 1 -raft-listen 127.0.0.1:8501 \
  -raft-peers 1=127.0.0.1:8501,2=127.0.0.1:8502,3=127.0.0.1:8503 \
  -raft-tick 20ms -raft-snapshot-threshold 1000 serve

# 自动启动 3 进程、选主、写入并校验三节点读取
./scripts/raft-cluster-test.sh

# 崩溃恢复验证（kill -9 后重启并逐 key 校验）
KEYS=2000 SYNC=interval ./scripts/crash-test.sh

# 测试与短基准
go test ./...
go test ./internal/storage/lsm -race
go test ./internal/storage/lsm -bench=. -run '^$'

# 或使用 Makefile
make build && make test
```

> 当前 `cmd/shalekv` 默认通过 `internal/storage` 操作单机 LSM;加 `-raft-id` 后由 `internal/raftkv` 接管 SET/GET/DEL/EXISTS/EXPIRE/TTL/CAS，三节点已端到端验证。分片尚未接入；Raft 模式暂不支持 Batch/MGET。

## 诚实声明

- 教学级项目:聚焦核心链路与量化验证,不做生产级边缘 case;
- 每份对比报告允许"我方落后"的结论——数据真实是第一纪律;
- 技术文档会随实验结论与实现进展持续修订。
