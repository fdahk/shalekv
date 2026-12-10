// Package seckill 实现秒杀应用（M2.5）。
//
// 设计：自研令牌桶做入口限流，然后对库存 key 执行原子 CAS 预扣。没有
// “先查后减”的窗口，也不引入 Redis/MQ 等外部中间件；请求 ID 用于幂等，
// 避免客户端重试导致重复扣减。
//
// 计划 API：
//   - New(engine, Config) (*Service, error)
//   - Reserve(userID, requestID string) (Result, error)
//   - 指标：TPS、售罄率、超卖数（必须恒为 0）
//
// 状态：占位。
package seckill
