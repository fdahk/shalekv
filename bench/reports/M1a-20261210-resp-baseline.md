# M1a RESP 基线报告（2026-12-10）

> 这是 M1a 的第一份自测基线：真实 TCP + RESP 报文 + 自研 load generator。
> 单机 loopback，结论只代表本机与当前实现，不是与其他引擎的对比结论。
> 环境见 [`env.txt`](M1a-20261210-resp-baseline/env.txt)，原始数据见同目录 JSON，复跑见 [`commands.sh`](M1a-20261210-resp-baseline/commands.sh)。

## 1. 结论

| 项 | 结果 |
|---|---|
| RESP 端到端 | SET / GET / DEL / EXISTS / EXPIRE / TTL / CAS / PING 经真实 TCP 报文验证 |
| 写吞吐 | 74,624 ops/s（16 连接，100B value，sync=interval） |
| 混合吞吐 | 84,916 ops/s（50/50 均匀）；88,073 ops/s（50/50 Zipf） |
| 只读吞吐 | 89,068 ops/s |
| P99 | 写 683µs；混合 390µs；Zipf 353µs；只读 342µs |
| error reply | 四组负载均为 0 |
| `kill -9` 恢复 | interval 2000/2000；always 200/200 |
| M1a 写 ≥5w ops/s | 本机达标 |

## 2. 环境

| 项 | 值 |
|---|---|
| 机器 | Apple M5 Pro，18 核 |
| 内存 | 48 GiB |
| OS | macOS 26.4（Darwin arm64） |
| 磁盘 | APFS，Apple Fabric，SSD |
| Go | go1.26.5 darwin/arm64 |
| 提交 | `43d6b1c` + 未提交的 M1a 改动 |
| 构建 | `go build -o shalekv ./cmd/shalekv` |
| 服务 | `./shalekv -dir <data> -addr 127.0.0.1:7394 serve` |
| 引擎默认值 | memtable 4MiB，block cache 8MiB，sync=interval(1s)，L0 trigger=4，L0..L6 |
| 数据集 | 4 组负载后磁盘占用 21 MiB |

## 3. 被测链路

```mermaid
flowchart LR
    LG["shalekv-bench<br/>16 连接"] -->|RESP over loopback| SV["shalekv serve<br/>每连接一个 goroutine"]
    SV --> CMD["command.Executor<br/>参数校验/TTL/CAS"]
    CMD --> ENG["LSM engine<br/>WAL · MemTable · SSTable"]
    ENG --> DISK["APFS SSD<br/>WAL / SST / Manifest"]
```

本轮新增并参与实测的代码：

- `internal/resp`：RESP2 编解码，二进制安全，长度上限，数组/内联命令；
- `internal/command`：PING/SET/GET/DEL/EXISTS/EXPIRE/TTL/CAS；
- `internal/server`：监听、连接生命周期、流水线请求、协议错误、优雅关闭；
- `internal/storage/lsm`：新增 `TTL(key)` 与原子 `Expire(key, ttl)`；
- `bench/loadgen` 与 `cmd/shalekv-bench`：自研压测客户端；
- `cmd/shalekv serve`：把 RESP 服务接入主程序。

## 4. 负载模型

所有负载使用 16 个连接、100,000 个 key、100B value、`sync=interval`、默认引擎参数。

| 组 | 时长 | 读写比 | key 分布 | 说明 |
|---|---|---|---|---|
| write | 5s | 0 / 100 | uniform | 纯覆盖写，含 WAL/memtable/flush/compaction |
| mixed-uniform | 5s | 50 / 50 | uniform | 读写混合，覆盖随机 key |
| mixed-zipf | 5s | 50 / 50 | zipf(s=1.2) | 热点 key 更集中 |
| read-only | 3s | 100 / 0 | uniform | 承接前几组写入的数据，只读 |

## 5. 结果

| 组 | ops | throughput | P50 | P99 | P999 | misses | errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| write | 373,127 | 74,624 ops/s | 191µs | 683µs | 4,533µs | 0 | 0 |
| mixed-uniform | 424,589 | 84,916 ops/s | 169µs | 390µs | 3,372µs | 2,084 | 0 |
| mixed-zipf | 440,377 | 88,073 ops/s | 163µs | 353µs | 3,401µs | 73 | 0 |
| read-only | 267,221 | 89,068 ops/s | 170µs | 342µs | 494µs | 747 | 0 |

原始数据：

- [`write.json`](M1a-20261210-resp-baseline/write.json)
- [`mixed-uniform.json`](M1a-20261210-resp-baseline/mixed-uniform.json)
- [`mixed-zipf.json`](M1a-20261210-resp-baseline/mixed-zipf.json)
- [`read-only.json`](M1a-20261210-resp-baseline/read-only.json)

## 6. 观察与解释

1. **纯写低于混合/只读**：每次写都要经过 WAL append、memtable 插入，并在阈值触发 flush/compaction；GET 不进入写路径，所以混合负载的 ops/s 反而更高。
2. **写 P999 明显高于 P99**：写 P99 683µs、P999 4.5ms，尾部大概率来自后台 flush/compaction 与 1s 周期 fsync 的争用。当前引擎没有 stall/暂停埋点，M1b 必须先补可观测性再调优。
3. **Zipf 略快于均匀**：热点集中使活跃 key 更少，memtable/block cache 命中更高；misses 73 对 2,084 也印证了热点命中。
4. **只读 P999 494µs**：没有写路径与后台 flush，尾部显著收敛。
5. **misses 不是错误**：写阶段按随机 key 覆盖 10 万个 key，读阶段会读到尚未写入的 key；loadgen 将 null bulk 计为 miss，只有协议/服务错误计为 error。
6. **客户端开销未剥离**：延迟是客户端观测的 RTT，包含 RESP 解码与 Go 客户端分配；服务端内部耗时尚未埋点，当前数字可能低估服务端能力。

## 7. 崩溃恢复

验证脚本：[`scripts/crash-test.sh`](../../scripts/crash-test.sh)。

流程：启动服务 → 通过 RESP 写入 N 个 key 并统计 `+OK` → `kill -9` 服务进程 → 同目录重启 → 逐个 `GET` 校验值。

| 场景 | 已确认写入 | 恢复读取 | 结果 |
|---|---:|---:|---|
| `sync=interval`，2000 key | 2000/2000 | 2000/2000 | PASS |
| `sync=always`，200 key | 200/200 | 200/200 | PASS |

复跑：

```bash
KEYS=2000 SYNC=interval ./scripts/crash-test.sh
KEYS=200   SYNC=always   ./scripts/crash-test.sh
```

边界说明：`kill -9` 验证的是进程崩溃恢复，OS page cache 仍然存活；`sync=always` 覆盖了逐写 fsync 路径，但仍不等于断电/磁盘故障注入。后者属于 M3 故障注入范围。

## 8. 局限性（诚实声明）

- 没有 warmup，第一轮包括冷 cache；
- 每组只跑一次（5s/3s），没有置信区间与重复运行；
- 归档的是聚合 JSON，尚无逐 op 直方图与 CPU/磁盘 profile；
- 本报告只包含自研引擎的基线，不含对比；首份 bbolt 对照见 [`M1a-20261210-engine-compare.md`](M1a-20261210-engine-compare.md)，BadgerDB / Redis 对比待补；
- loopback 没有真实网络 RTT，结果不能直接外推到多机；
- 引擎参数为默认值，未做 compaction/Bloom/block cache 调优。

## 9. 复跑

```bash
# 在仓库根目录
go build -o bin/shalekv ./cmd/shalekv
go build -o bin/shalekv-bench ./cmd/shalekv-bench

rm -rf /tmp/shalekv-bench-m1a
./bin/shalekv -dir /tmp/shalekv-bench-m1a -addr 127.0.0.1:7394 serve &

./bin/shalekv-bench -addr 127.0.0.1:7394 -keys 100000 -value-size 100 \
  -concurrency 16 -duration 5s -read-ratio 0 -dist uniform -json

./bin/shalekv-bench -addr 127.0.0.1:7394 -keys 100000 -value-size 100 \
  -concurrency 16 -duration 5s -read-ratio 0.5 -dist zipf -json
```

## 10. 下一步

1. **M1b 可观测性**：引擎内记录 flush/compaction 暂停、读放大、写放大、空间放大，解释 P999。
2. **对比报告**：已完成 bbolt 首版（[引擎对比](M1a-20261210-engine-compare.md)），继续补 BadgerDB/Redis。
3. **实验方法升级**：warmup、重复 3 次、逐 op 直方图、CPU/磁盘 profile。
4. **fsync 策略实验**：always / interval / never 三组同负载对比。
5. **RESP 扩展**：按 M2/M2.5 需求补 SCAN/有序遍历等能力。
