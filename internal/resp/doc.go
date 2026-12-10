// Package resp 实现 shalekv 使用的 Redis RESP2 协议子集。
//
// 本包不负责网络：只把字节解析成命令、把回复编码成字节。连接生命周期、
// 流水线、半包/粘包处理属于 internal/server。
//
// 支持：
//   - 请求：bulk string 数组 + inline 命令
//   - 回复：simple string、error、integer、bulk string、array
//   - null bulk string 与 null array
//   - 对不可信输入做行/块/数组长度上限，避免一次请求打爆内存
//
// bulk payload 按长度读取而不是按分隔符，因此二进制 key/value 安全。
// inline 命令按空白切分、不支持引号，只用于 nc/telnet 手工测试。
package resp
