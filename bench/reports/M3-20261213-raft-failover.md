# M3 Raft 故障注入：kill -9 leader 报告（2026-12-13）

> 本轮不起新代码路径，验证已有 Raft + TCP + RESP 在真实进程崩溃下的行为：leader 被 kill -9 后，剩余节点重选、继续写，旧 leader 重启后追平。
> 环境见 [`env.txt`](M3-20261213-raft-failover/env.txt)，原始输出见 [`test.log`](M3-20261213-raft-failover/test.log)，复跑见 [`commands.sh`](M3-20261213-raft-failover/commands.sh)。

## 1. 结论

```text
initial leader: node 2 (RESP 7602)
killed leader node 2
new leader: node 1 (RESP 7601)
PASS: kill -9 leader, re-election, write, restart and catch-up
```

| 阶段 | 预期 | 结果 |
|---|---|---|
| 初始 | 3 节点选出 leader | 节点 2 |
| kill -9 leader | 剩余 2 节点在选举超时后重选 | 节点 1 |
| 故障期间写 | 新 leader 接受 SET | `SET after crash` 返回 OK |
| 存活节点读 | 两个存活节点读到 `after=crash` | 通过 |
| 重启旧 leader | 以 follower 身份追平新写入 | `GET after` 返回 `crash` |

## 2. 脚本流程

```mermaid
flowchart TD
    A["启动 3 进程"] --> B["SET 探测 leader"]
    B --> C["写 base=before"]
    C --> D["kill -9 leader"]
    D --> E["剩余节点选举"]
    E --> F["新 leader SET after=crash"]
    F --> G["存活节点 GET after"]
    G --> H["重启旧 leader"]
    H --> I["旧 leader GET after 轮询"]
    I --> J["PASS"]
```

脚本：[`scripts/raft-failover-test.sh`](../scripts/raft-failover-test.sh)。

关键点：

- 用 `kill -9` 模拟无优雅关闭，WAL/HardState 必须靠自身持久化恢复；
- 旧 leader 重启后可能仍认为自己是 leader，收到更高 term 的 AppendEntries 后必须退位；
- 旧 leader 的日志可能包含未提交后缀，Raft 通过 prevLog/冲突截断修正；
- 测试只看 RESP 读结果，不依赖内部状态，贴近真实客户端。

## 3. 测试环境与限制

- 单机 3 进程，127.0.0.1，20ms tick；
- 没有网络分区/延迟/丢包，只验证进程崩溃；
- 没有同时 kill 两个节点（会失去 quorum，预期不可用）；
- 没有快照触发；本轮日志较短，旧 leader 通过日志追平；
- 没有客户端重试/leader 路由，测试手动探测新 leader；
- TTL/CAS 未在本脚本中重复验证（已有单独测试）。

## 4. 下一步

1. 随机 kill/重启 follower，验证多轮故障后的日志一致性；
2. 网络分区/延迟注入（chaos runner）；
3. leader 故障期间快照 + 旧 leader 通过 InstallSnapshot 追平；
4. 自动快照阈值；
5. 成员变更与分片。
