# scripts — 本地实验脚本

计划中的脚本(均为可复跑、无交互):

| 脚本 | 用途 | 里程碑 | 状态 |
|---|---|---|---|
| `dev-cluster.sh` | 启动 3 个本地进程,端口隔离模拟 3 节点 | M3 | 由 `raft-cluster-test.sh` 覆盖 |
| `raft-cluster-test.sh` | 启动 3 进程 Raft RESP 集群,探测 leader,写入并校验三节点读取 | M3 | 已可用 |
| `raft-failover-test.sh` | kill -9 leader,验证重选、继续写、旧 leader 重启追平 | M3 | 已可用 |
| `crash-test.sh` | 写入 ack 后 kill -9,重启并逐 key 校验 | M1a/M3 | 已可用 |
| `bench-run.sh` | 固定环境跑一组负载并归档到 `bench/reports/` | M1a | 见报告内 `commands.sh` |

约定:

- 脚本头部声明依赖与安全边界;
- 输出目录统一放 `bench/reports/<实验名>/`;
- 不把交互式步骤藏进脚本。

当前状态:`crash-test.sh` 已实测(`KEYS=2000 SYNC=interval` 与 `KEYS=200 SYNC=always` 均 100% 恢复);`raft-cluster-test.sh` 已实测三进程选主与三节点读取;`raft-failover-test.sh` 已实测 kill -9 leader 后重选与旧 leader 追平;其余脚本待补。
