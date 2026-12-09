# 01 RESP 协议与 KV API 实现

> 本文回答：RESP2/RESP3 协议长什么样？Redis、Valkey、KeyDB、Dragonfly、Garnet、Twemproxy、Codis 各自怎么实现？shalekv 应该支持哪些命令、怎么解析、怎么和分片/路由结合、怎么验收？

---

## 1. 目标与边界

目标：让 `redis-cli -p <port>` 能直接操作 shalekv，并让 Go/Python/Java 客户端能把它当 Redis 用。

边界：

- **只实现 KV 子集**：SET/GET/DEL/EXISTS/EXPIRE/TTL/SCAN/MGET/MSET/SETNX/CAS；
- **不做完整 Redis**：不做 List/Hash/Set/ZSet/Stream/PubSub/Lua/事务（第一版）；
- **协议优先 RESP2**，RESP3 可选；
- **集群协议可选**：第一版单 endpoint + 网关，不实现 MOVED/ASK。

---

## 2. RESP 协议要点

### 2.1 RESP2 类型

| 类型 | 前缀 | 示例 | 用途 |
|---|---|---|---|
| Simple String | `+` | `+OK\r\n` | 状态回复 |
| Error | `-` | `-ERR unknown command\r\n` | 错误 |
| Integer | `:` | `:1\r\n` | 计数 |
| Bulk String | `$` | `$5\r\nhello\r\n` | 二进制安全字符串 |
| Null Bulk | `$-1\r\n` |  | 不存在 |
| Array | `*` | `*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n` | 多值 |
| Null Array | `*-1\r\n` |  | 空数组 |

请求通常是“bulk string 数组”：

```text
*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
```

也支持 inline command（`SET foo bar\r\n`），但客户端一般用数组。

### 2.2 RESP3 增量

| 类型 | 前缀 | 用途 |
|---|---|---|
| Null | `_` | 统一 null |
| Boolean | `#` | true/false |
| Double | `,` | 浮点 |
| Big Number | `(` | 大整数 |
| Bulk Error | `!` | 错误 + 详情 |
| Verbatim String | `=` | 带格式字符串 |
| Map | `%` | 键值对 |
| Set | `~` | 无序集合 |
| Push | `>` | 服务端推送 |

第一版只实现 RESP2 即可；RESP3 可以在 `HELLO 3` 后启用，但不是必需。

### 2.3 解析要点

- 增量解析：TCP 半包/粘包；先读前缀，再读长度，再读 payload；
- 最大长度限制：key/value/array 长度要有上限，防止 OOM；
- 二进制安全：key/value 可以包含 `\0`；
- CRLF 校验：协议错误要返回 `-ERR Protocol error`；
- 流水线：一次读多个命令，按顺序回复；
- 超时/空闲连接：读超时、写超时、最大连接数。

---

## 3. 业界实现对比

| 实现 | 语言 | 定位 | 协议 | 集群 | 特点 |
|---|---|---|---|---|---|
| **Redis** | C | 原版 | RESP2/RESP3 | Redis Cluster（16384 槽） | 单线程事件循环；命令表；生态最大 |
| **Valkey** | C | Redis 分支 | RESP2/RESP3 | Cluster | Linux 基金会；兼容 Redis |
| **KeyDB** | C++ | 多线程 Redis | RESP2/RESP3 | Cluster | 多线程；兼容 |
| **Dragonfly** | C++ | 高性能 Redis 兼容 | RESP2/RESP3 | Cluster（部分） | 多线程、无 fork |
| **Garnet** | C# | Microsoft Redis 兼容 | RESP2/RESP3 | Cluster（部分） | 高性能、.NET 生态 |
| **Twemproxy** | C | 代理 | RESP | 无（自己做分片） | 简单代理；不支持多 key |
| **Codis** | Go | 代理 + 分片 | RESP | 自定义 | 国内广泛使用；Proxy + Dashboard |
| **redis-py/go-redis/Jedis/Lettuce** | 多语言 | 客户端 | RESP2/RESP3 | Cluster | 客户端缓存 slot map |

### 3.1 Redis 的命令层

- 命令表：命令名 → 处理函数 + 参数校验 + 时间复杂度；
- 单线程事件循环：命令串行执行，天然原子；
- 多线程只用于 IO（Redis 6+），命令执行仍单线程；
- 过期键：惰性删除 + 定期采样；
- 持久化：RDB/AOF，与命令层解耦。

### 3.2 Redis Cluster 协议

- 16384 个 slot；`CRC16(key) % 16384`；
- 客户端缓存 `slot → node`；`CLUSTER SLOTS`/`CLUSTER SHARDS` 获取；
- 请求打错节点：`MOVED <slot> <host>:<port>`（永久）、`ASK <slot> <host>:<port>`（迁移中）；
- 跨槽多 key 操作受限；`MGET` 要求同槽（或用 hash tag `{user1}`）。
- 关键设计：**重定向由客户端处理，服务端不转发**。

### 3.3 代理路线

- Twemproxy/Codis：客户端连代理，代理按 key 分片转发；
- 优点：客户端简单；缺点：多一跳、代理瓶颈、跨 key 操作受限；
- Codis 用 Proxy + Dashboard + ZooKeeper/Etcd 做分片管理。

---

## 4. shalekv 的 KV API 设计

### 4.1 命令子集

| 命令 | 语义 | 返回 |
|---|---|---|
| `SET key value [EX seconds] [NX|XX]` | 写 | `+OK` / nil |
| `GET key` | 读 | bulk / nil |
| `DEL key [key ...]` | 删 | integer |
| `EXISTS key [key ...]` | 存在 | integer |
| `EXPIRE key seconds` | 设置 TTL | integer |
| `TTL key` | 剩余 TTL | integer |
| `MGET key [key ...]` | 批量读 | array |
| `MSET key value [key value ...]` | 批量写 | `+OK` |
| `SETNX key value` | 不存在才写 | integer |
| `SCAN cursor [MATCH pattern] [COUNT n]` | 游标扫描 | array |
| `CAS key expected value` | 自定义原子 CAS | integer |
| `PING` | 健康检查 | `+PONG` |
| `INFO` | 状态 | bulk |

> 第一版不要做 `MULTI/EXEC`、`EVAL`、`SUBSCRIBE`、`BLPOP`；这些会显著增加复杂度。

### 4.2 命令层结构

```go
type Command struct {
    Name string
    Arity int
    Handler func(conn *Conn, args [][]byte) Reply
    Write bool
}

type Reply interface {
    WriteTo(w *bufio.Writer) error
}
```

- 命令表：`map[string]*Command`；
- 参数校验：个数、类型、范围；
- 错误码：`ERR`、`WRONGTYPE`、`NOSUCHKEY`（自定义）、`NOT_LEADER`、`EPOCH_STALE`；
- 读写分离：读命令可路由到 follower（可选），写命令必须 leader。

### 4.3 与存储引擎的适配

| RESP 语义 | 引擎 API |
|---|---|
| `SET` | `Put` / `PutWithTTL` |
| `GET` | `Get` |
| `DEL` | `Delete` |
| `EXPIRE` | `PutWithTTL` |
| `TTL` | 读 TTL 元数据 |
| `MGET` | 多次 `Get` / 批量 |
| `MSET` | `Write(batch)` |
| `SETNX` | `CAS(key, nil, value)` |
| `CAS` | `CAS(key, expected, value)` |
| `SCAN` | `NewIterator(start, end)` + cursor |

- TTL 语义：过期键读不到；compaction 回收；
- CAS：单 key 原子；跨 key 事务不做；
- SCAN：游标可以是“最后返回的 key”，不保证快照；要文档化。

### 4.4 网络层

| 方案 | 优点 | 缺点 | 建议 |
|---|---|---|---|
| 一连接一 goroutine | 简单；Go 生态自然 | 连接多时调度/内存开销 | **第一版** |
| 事件循环（netpoll） | 高并发；可控 | 实现复杂；回调地狱 | 后续 |
| 读写分离 goroutine | 写不阻塞读 | 复杂度上升 | 可选 |

- 使用 `bufio.Reader/Writer`；读循环解析命令，写循环回复；
- 流水线：读循环尽量多读，按序回复；
- 背压：写缓冲满时阻塞读，避免 OOM；
- 超时：`SetReadDeadline`/`SetWriteDeadline`；
- 最大连接数/最大请求大小：防止资源耗尽。

### 4.5 与分片/路由的结合

| 方案 | 客户端 | 分片感知 | 建议 |
|---|---|---|---|
| 单 endpoint + 网关 | redis-cli 直连 | 网关感知 | **第一版** |
| 服务端转发 | 连任意节点 | 节点感知 | 过渡 |
| Redis Cluster 协议 | 客户端感知槽位 | 客户端感知 | 后续 |
| 代理（Codis 类） | 连代理 | 代理感知 | 可选 |

- 第一版：网关按 key 路由到 shard；命令层不感知分片；
- 跨 shard `MGET/MSET`：网关 fan-out，合并；
- `SCAN`：按 range 顺序合并多个 shard 的迭代器；
- 错误码：`NOT_LEADER`、`EPOCH_STALE`、`CROSS_SLOT`（如果做 Cluster 协议）。

### 4.6 兼容性验收

| 测试 | 工具 | 通过标准 |
|---|---|---|
| 基本命令 | `redis-cli` | SET/GET/DEL/EXPIRE/TTL/SCAN 正确 |
| 客户端 | go-redis / redis-py | 连接、读写、超时正常 |
| 压测 | `redis-benchmark` | QPS/P99 可测 |
| 协议边界 | 自写 fuzz | 半包/粘包/超长/非法字符不崩 |
| 集群（可选） | redis-cli -c | MOVED/ASK 正确 |

---

## 5. 路线图与风险

| 周 | 工作 | 交付 |
|---|---|---|
| W1 | RESP2 parser + 命令表 | redis-cli 可 SET/GET |
| W2 | TTL/CAS/SCAN/MGET/MSET | 命令子集完整 |
| W3 | 网络层 + 流水线 + 超时 | 压测通过 |
| W4 | 网关路由 + 错误码 | 多 shard 可用 |
| W5 | 兼容性测试 + fuzz | 报告 |

**风险**：

- 协议边界：半包/粘包/超长/非法字符，必须 fuzz；
- 集群语义：MOVED/ASK/跨槽限制，第一版不做要写清；
- 阻塞命令/事务/脚本：不支持要返回明确错误；
- 大 key/大 value：要有上限，避免 OOM；
- 单 endpoint 网关：要高可用，避免单点；
- 兼容性承诺：只承诺命令子集，不要宣称“完整 Redis 兼容”。
