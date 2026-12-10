// Package lock 实现租约式分布式锁（M2.5）。
//
// 设计：加锁时用 CAS 写入 owner + 过期时间；续租时先校验 owner 再刷新 TTL；
// 释放时同样校验 owner 后 CAS 删除。返回 fencing token，让被保护资源能够
// 拒绝已经过期的旧持有者写入，避免“锁过期但旧持有者仍在执行”的误锁。
//
// 计划 API：
//   - New(engine, Config) (*Service, error)
//   - Acquire(key, owner string, ttl time.Duration) (token uint64, err error)
//   - Renew(key, owner string, token uint64, ttl time.Duration) error
//   - Release(key, owner string, token uint64) error
//
// 状态：占位。
package lock
