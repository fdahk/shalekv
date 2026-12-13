# M3 Raft TCP 传输报告（2026-12-13）

> 本轮让 Raft 真正跨 TCP 连接运行：长度前缀帧、每 peer 串行写、入站连接跟踪、Tick/发送 Driver，并跑通三节点 Raft KV。
> 环境见 [`env.txt`](M3-20261213-tcp-transport/env.txt)，原始测试见 [`test.log`](M3-20261213-tcp-transport/test.log)，复跑见 [`commands.sh`](M3-20261213-tcp-transport/commands.sh)。

## 1. 结论

| 场景 | 结果 |
|---|---|
| 帧往返 | 含二进制 Data 的 Message 经 JSON + 4B 长度前缀往返一致 |
| 非法帧 | 0 长度、超 64MiB、截断头/负载都被拒绝 |
| TCP 单发 | transport 1 → transport 2，handler 收到一致消息 |
| 发送给自己 | 直接走本地 handler |
| 并发写同一 peer | 4×20 条消息无交错、无重复、无解码失败 |
| 三节点 Raft KV | 真实 TCP 上选主，Put 复制到三个引擎 |

全部测试在 `-race` 下通过。

## 2. 设计

### 帧格式

```text
+----------------+---------------------------+
| 4B length (BE) | JSON Message              |
+----------------+---------------------------+
```

- JSON 直接序列化 `Message`，`[]byte` 由标准库 base64；
- 单帧上限 64MiB，防止恶意长度导致大内存分配；
- 入站读到非法长度/截断直接关闭连接。

### 连接模型

```mermaid
flowchart LR
    D1["Driver 1"] -->|"ReadMessages"| T1["TCPTransport 1"]
    T1 -->|"dial + write lock"| T2["TCPTransport 2"]
    T2 -->|"read frame"| H2["handler: Raft.Step"]
    H2 --> N2["Raft 2"]
    N2 -->|"outbox"| D2["Driver 2"]
```

- 每个 peer 一个 `peerConn`，写锁保证帧不交错；
- 写失败关闭旧连接并重试一次；
- 入站连接记录在 `inbound`，`Close` 时统一关闭，避免 accept 协程永久阻塞；
- `Close` 幂等，等待所有协程退出。

### Driver

- 入站 handler：`node.Step(msg)`，然后非阻塞唤醒 `wake`；
- 循环：定时 `node.Tick()` + 读 `node.ReadMessages()` 发送；
- 出站发送串行化，避免多个 goroutine 写同一连接；
- 记录第一个发送错误，测试可检查 `driver.Err()`。

## 3. 测试

```text
TestMessageFrameRoundTrip      PASS
TestReadMessageRejectsBadSize  PASS
TestTCPTransportSendReceive    PASS
TestTCPTransportConcurrentSend PASS
TestTCPTransportClosed         PASS
TestRaftKVOverTCP              PASS
```

三节点 TCP 测试：

1. 三个 transport 监听 `127.0.0.1:0`，拿到实际地址后互相 `SetPeers`；
2. 每个节点独立 engine + Raft 存储 + Driver，tick 2ms；
3. 等待任意节点成为 leader；
4. leader.Put(`tcp=ok`) 后轮询三个引擎，全部读到 `ok`。

## 4. 局限性（诚实声明）

- **无 TLS/认证**：只适合本地实验/受信网络；
- **每条消息独立 JSON**：没有批量/压缩，帧开销大；
- **拨号超时 2s、写超时 2s**：没有指数退避/连接池上限；
- **没有断线重连状态机**：靠下一次 Send 重新 dial；
- **Driver 轮询 Tick**：不是精确时钟，选举/心跳精度受 tick 间隔影响；
- **没有快照/成员变更/ReadIndex**：这些仍是后续工作；
- 老 leader 被隔离后本地 `Get` 仍可能返回旧值，线性读必须走 `GetLinearizable` 且路由到 leader。

## 5. 下一步

1. 快照与日志压缩（避免重启全量重放）；
2. ReadIndex/Lease Read（替代 noop 读屏障）；
3. 成员变更与请求去重；
4. `internal/shard` 多 Raft 组分片；
5. chaos：随机断连/延迟/分区下验证选举与线性读。
