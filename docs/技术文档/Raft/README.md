# Raft：业界实现逐篇分析

> 本目录按「一个业界实现一篇」组织。先读 `00` 总览，再按需读具体实现。
> 统一关注：状态机/日志/持久化/快照/成员变更/读路径/Multi-Raft/测试。

| 文档 | 语言 | 定位 | 一句话 |
|---|---|---|---|
| [00 Raft 实现总览与对比](00-Raft实现总览与对比.md) | — | 横向对比 | 模块、日志存储、快照、成员、读路径的取舍 |
| [01 etcd-io/raft](01-etcd-raft.md) | Go | 可复用库 | `Ready` 分层最清晰，工业验证最广 |
| [02 hashicorp/raft](02-hashicorp-raft.md) | Go | 可复用库 | 封装完整，Consul/Nomad/Vault 在用 |
| [03 TiKV raft-rs 与 Multi-Raft](03-TiKV-raft-rs与MultiRaft.md) | Rust | 可复用库 | Multi-Raft、批处理、与 raft-engine 配合 |
| [04 CockroachDB Raft](04-CockroachDB-Raft.md) | Go | 内置 | Range 级 Raft + leaseholder + joint consensus |
| [05 Dragonboat](05-Dragonboat.md) | Go | 可复用库 | 多组 Raft、高吞吐、NodeHost 模型 |

## 阅读建议

- 想理解 **接口分层**：读 01。
- 想快速 **做一个可靠单组 Raft**：读 02。
- 想做 **Multi-Raft/分片**：读 03/04/05。
- 想做 **shalekv 自研**：先读 01 的 `Ready` 契约，再读 02 的工程封装。
