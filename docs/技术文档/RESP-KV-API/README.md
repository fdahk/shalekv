# RESP / KV API：业界实现逐篇分析

> 本目录按「一个业界实现一篇」组织。先读 `00` 总览，再按需读具体实现。
> 统一关注：协议解析、命令层、线程模型、持久化、集群/代理、Redis 兼容边界。

| 文档 | 实现 | 定位 | 一句话 |
|---|---|---|---|
| [00 RESP 与 KV API 总览](00-RESP与KV-API总览.md) | — | 横向对比 | RESP2/3、命令子集、网络层、集群的取舍 |
| [01 Redis RESP 与命令层](01-Redis-RESP与命令层.md) | Redis | 原版 | 单线程命令执行 + 事件循环 + 命令表 |
| [02 Valkey](02-Valkey-Redis分支.md) | Valkey | Redis 分支 | Linux 基金会治理，BSD 许可，兼容 Redis |
| [03 KeyDB](03-KeyDB多线程.md) | KeyDB | 多线程 Redis | 多线程 IO/命令，兼容 Redis |
| [04 Dragonfly](04-Dragonfly.md) | Dragonfly | 高性能兼容 | 多线程、shared-nothing、DashTable |
| [05 Garnet](05-Garnet.md) | Garnet | 微软兼容实现 | C#、RESP、存储分层、集群 |
| [06 Twemproxy 与 Codis](06-Twemproxy与Codis代理.md) | 代理 | 代理分片 | 客户端连代理，代理做分片/转发 |

## 阅读建议

- 想理解 **协议/命令层**：读 01。
- 想理解 **多线程 Redis**：读 03/04。
- 想理解 **非 C 实现**：读 05。
- 想做 **代理分片**：读 06。
