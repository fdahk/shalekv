# 02 Valkey（Redis 分支）

> 一句话：Valkey 是 Redis 许可变更后由 Linux 基金会托管的分支，保持 RESP/命令兼容，采用 BSD 许可，目标是 open governance。

---

## 1. 背景

- Redis 2024 年更改许可证（RSALv2/SSPL），社区分叉出 Valkey；
- Valkey 由 Linux Foundation 托管，BSD 许可；
- 兼容 Redis 协议/命令/客户端；
- 多家云厂商/公司参与。

---

## 2. 与 Redis 的关系

| 维度 | Redis | Valkey |
|---|---|---|
| 许可 | RSALv2/SSPL（部分版本） | BSD |
| 治理 | Redis Ltd. | Linux Foundation |
| 协议 | RESP2/3 | RESP2/3 |
| 命令 | 完整 | 兼容 + 增量 |
| 集群 | Redis Cluster | 兼容 |
| 生态 | 最大 | 逐步增长 |

---

## 3. 技术路线

- 保持 C 实现、单线程命令执行、事件循环；
- 继续做性能/内存优化；
- 增加新命令/模块；
- 兼容 Redis 客户端/工具。

---

## 4. 优点

- 许可友好（BSD）；
- 兼容 Redis，迁移成本低；
- 开放治理，厂商参与；
- 持续维护。

## 5. 缺点/代价

- 生态/资料不如 Redis；
- 与 Redis 分叉后可能逐渐分化；
- 新特性接受度待验证；
- 云厂商支持程度不一。

---

## 6. 对 shalekv 的启示

1. **协议兼容比实现重要**：Valkey 能起来，是因为 RESP/命令兼容。
2. **许可/治理是长期问题**：如果 shalekv 要开源，选一个明确许可。
3. **不要追新命令**：先做核心 KV 子集。
4. **客户端兼容测试**：用 Redis 客户端测 Valkey/shalekv，是同一套方法。
5. **分支的教训**：兼容层要独立于内核，方便替换。

---

## 7. 读文档入口

- Valkey 官网/文档：Commands、Protocol、Cluster；
- 源码：与 Redis 同源，重点看 `src/server.c`、`src/networking.c`、`src/cluster.c`。
