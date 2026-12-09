# deploy/k8s — K8s 部署

M4 计划,只做使用层,不开发 Operator/client-go:

- `StatefulSet`:3 副本,稳定标识 `shalekv-0/1/2`,有序启动;
- `Headless Service`:`clusterIP: None`,DNS 返回全部 Pod IP,供 Raft peer 发现;
- `PVC`:每个 Pod 独立持久卷,重建后数据保留;
- 启动时解析 peers 并通过 ConfChange 自动注册。

## 自愈验收

删除 Pod → StatefulSet 重建 → 挂载 PVC → DNS 更新 → 追平日志/安装快照 → 恢复服务,数据不丢。

当前状态:占位。manifests 在 M4 落地,先于实现不写「看起来能 apply」的假 YAML。
