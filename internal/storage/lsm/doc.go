// Package lsm 实现一个带分层的 LSM-Tree 键值存储引擎。
//
// 写路径：先追加 CRC 保护的 WAL，再写入跳表 memtable；memtable 写满后冻结为
// immutable memtable，由后台 flush 成不可变的 L0 SSTable。每个 SSTable 包含
// 数据块、索引块、Bloom 过滤器和带校验和的 footer。manifest 用 JSON 全量快照
// 记录当前文件集合，通过“临时文件 + rename + 目录 fsync”原子替换。
//
// 读路径：依次检查 mutable memtable、immutable memtable、L0（从新到旧），
// 再在更深层二分查找单个文件。点查会先问 Bloom 过滤器，再走共享的 LRU block
// cache；迭代器合并所有数据源，并按快照序列号过滤版本。
//
// 分层 compaction：L0 文件数达到阈值时合并；更深层按字节目标触发。compaction
// 会丢弃比最老存活快照更旧的版本，并在确认下层不可能有更老值时删除墓碑。
//
// 迭代器会 pin 住 readState，并对活跃 memtable 持有读锁；调用方必须尽快 Close。
// 在 DB.Close 之前，必须先关闭快照和迭代器。
//
// 这是教学级引擎：优先保证正确性边界清晰，不追求生产级特性。已知限制：写操作由
// 单把互斥锁串行化且没有 group commit；SSTable reader 在 DB 生命周期内常驻；
// compaction 是单线程；没有块压缩与写停顿控制器；manifest 是全量 JSON 快照，
// 不是追加式 edit log。
package lsm
