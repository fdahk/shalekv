# 01 Redis RESP 与命令层

> 一句话：Redis 用单线程事件循环执行命令，命令表负责解析/校验/执行；RESP 是它的线协议，RESP3 增加了 map/set/push 等类型。

---

## 1. 协议

- RESP2：`+` 状态、`-` 错误、`:` 整数、`$` bulk、`*` 数组；
- RESP3：`_` null、`#` bool、`,` double、`%` map、`~` set、`>` push；
- 请求是 bulk string 数组；支持 inline command；
- 支持 pipelining。

---

## 2. 命令层

| 组件 | 职责 |
|---|---|
| 命令表 | 命令名 → 处理函数/参数/标志 |
| 解析 | 读命令 + 参数 |
| 校验 | 参数个数/类型/范围 |
| 执行 | 调用数据结构操作 |
| 回复 | 编码 RESP |

- 命令串行执行，天然原子；
- 慢命令会阻塞所有客户端（如 `KEYS`）；
- 过期键：惰性删除 + 定期采样。

---

## 3. 线程模型

- 主线程：事件循环 + 命令执行；
- IO 线程（Redis 6+）：读写 socket/协议解析；
- 后台线程：fsync、AOF rewrite、惰性删除；
- 命令执行仍单线程，保证原子性。

---

## 4. 持久化与集群

- RDB：快照；
- AOF：追加命令日志；
- Cluster：16384 槽 + MOVED/ASK；
- Sentinel：主从故障转移。

---

## 5. 优点

- 单线程命令执行，语义简单；
- 协议简单，生态最大；
- 命令表清晰，易扩展；
- 性能足够（内存操作）；
- 客户端/工具丰富。

## 6. 缺点/代价

- 单线程执行，CPU 密集命令会阻塞；
- 大 key/慢命令影响所有客户端；
- Cluster 异步复制可能丢写；
- 持久化/复制有取舍；
- 功能太多，完整兼容成本高。

---

## 7. 对 shalekv 的启示

1. **命令表照抄**：命令名 → handler + arity + flags。
2. **第一版一连接一 goroutine**：Go 生态自然，不必做事件循环。
3. **慢命令要限制**：`SCAN` 用游标，避免 `KEYS`。
4. **单线程语义**：shalekv 的写锁已经串行化，读可以并发；要明确原子性边界。
5. **不要承诺完整兼容**：只承诺命令子集。

---

## 8. 读源码/文档入口

- Redis 文档：Protocol specification、Command reference、Cluster spec；
- 源码：`src/server.c`（命令表/事件循环）、`src/networking.c`（协议）、`src/cluster.c`。
