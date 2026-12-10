// Package app 承载建立在自研 KV 引擎之上的业务应用：秒杀、排行榜、租约锁、
// 数据同步引擎与 mini-DFS 元数据。
//
// 应用是引擎的消费者，不是引擎的一部分：只允许使用 KV 能力面（CAS、TTL、
// 有序遍历、快照），不得 import 具体存储实现。这样应用层暴露的问题才能
// 回灌成引擎 API/一致性/性能问题，而不是被第三方中间件掩盖。
//
// 状态：占位（M2.5 的秒杀/排行榜/锁，M2.6/M2.7 的同步引擎/DFS）。
package app

// Service 是每个应用模块都要实现的统一生命周期接口。
type Service interface {
	Start() error
	Stop() error
}
