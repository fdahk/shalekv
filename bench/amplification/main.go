// Command amplification 直接调用自研 LSM 引擎，测量读/写放大与维护停顿。
//
// 设计点：
//   - 顺序写入固定长度的 key/value，避免 CLI/REPL 的解析开销污染结果；
//   - memtable 默认 1MiB，是为了在较少数据量下触发多次 flush/compaction，
//     否则默认 4MiB 在 10 万个小 key 下可能只 flush 一两次，放大数据没有代表性；
//   - 读阶段只读前 gets 个 key，保证每个 key 一定存在，miss 不会污染读放大；
//   - 计数器是进程内累计值，所以每次运行都用全新临时目录，避免复用旧数据；
//   - 默认删除临时目录，只有 -keep 时才保留，避免误删用户目录。
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"shalekv/internal/storage"
)

type result struct {
	Keys      int           `json:"keys"`
	ValueSize int           `json:"value_size"`
	Gets      int           `json:"gets"`
	Memtable  int           `json:"memtable_bytes"`
	WriteMS   float64       `json:"write_ms"`
	ReadMS    float64       `json:"read_ms"`
	Stats     storage.Stats `json:"stats"`
}

func main() {
	keys := flag.Int("keys", 100_000, "写入的 key 数")
	valueSize := flag.Int("value-size", 16, "value 字节数")
	gets := flag.Int("gets", 1_000, "点查次数")
	memtableMB := flag.Int("memtable-mb", 1, "memtable 大小(MiB)")
	base := flag.String("base", os.TempDir(), "临时目录的父目录")
	keep := flag.Bool("keep", false, "保留临时数据目录")
	doFlush := flag.Bool("flush", true, "写完后强制 flush")
	doCompact := flag.Bool("compact", true, "写完后强制 compact")
	jsonOut := flag.Bool("json", false, "输出 JSON")
	flag.Parse()

	if *keys <= 0 || *gets <= 0 || *valueSize < 0 || *memtableMB <= 0 {
		fmt.Fprintln(os.Stderr, "keys/gets/memtable-mb 必须为正，value-size 不能为负")
		os.Exit(2)
	}

	dir, err := os.MkdirTemp(*base, "shalekv-amp-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建临时目录:", err)
		os.Exit(1)
	}
	if !*keep {
		defer os.RemoveAll(dir)
	}
	fmt.Fprintf(os.Stderr, "data dir: %s\n", dir)

	db, err := storage.Open(storage.Options{
		Dir:            dir,
		MemTableSize:   *memtableMB << 20,
		BlockCacheSize: 8 << 20,
		SyncMode:       storage.SyncNever,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "打开引擎:", err)
		os.Exit(1)
	}
	defer db.Close()

	keySet := make([][]byte, *keys)
	for i := range keySet {
		keySet[i] = fmt.Appendf(nil, "key:%08d", i)
	}
	value := bytes.Repeat([]byte{'v'}, *valueSize)

	writeStart := time.Now()
	for _, key := range keySet {
		if err := db.Put(key, value); err != nil {
			fmt.Fprintln(os.Stderr, "写入:", err)
			os.Exit(1)
		}
	}
	writeElapsed := time.Since(writeStart)

	if *doFlush {
		if err := db.Flush(); err != nil {
			fmt.Fprintln(os.Stderr, "flush:", err)
			os.Exit(1)
		}
	}
	if *doCompact {
		if err := db.Compact(); err != nil {
			fmt.Fprintln(os.Stderr, "compact:", err)
			os.Exit(1)
		}
	}

	readStart := time.Now()
	for i := 0; i < *gets; i++ {
		key := keySet[i%len(keySet)]
		if _, err := db.Get(key); err != nil {
			fmt.Fprintf(os.Stderr, "读取 %s: %v\n", key, err)
			os.Exit(1)
		}
	}
	readElapsed := time.Since(readStart)

	res := result{
		Keys:      *keys,
		ValueSize: *valueSize,
		Gets:      *gets,
		Memtable:  *memtableMB << 20,
		WriteMS:   float64(writeElapsed.Microseconds()) / 1000,
		ReadMS:    float64(readElapsed.Microseconds()) / 1000,
		Stats:     db.Stats(),
	}

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(res); err != nil {
			fmt.Fprintln(os.Stderr, "编码 JSON:", err)
			os.Exit(1)
		}
		return
	}

	s := res.Stats
	fmt.Printf("keys=%d value_size=%d gets=%d memtable=%dMiB\n", res.Keys, res.ValueSize, res.Gets, res.Memtable>>20)
	fmt.Printf("write=%.2fms read=%.2fms\n", res.WriteMS, res.ReadMS)
	fmt.Printf("get_calls=%d sst_probes=%d sst_reads=%d block_reads=%d\n",
		s.GetCalls, s.SSTProbes, s.SSTReads, s.BlockReads)
	fmt.Printf("bloom_checks=%d bloom_negatives=%d read_amp=%.3f\n",
		s.BloomChecks, s.BloomNegatives, s.ReadAmp)
	fmt.Printf("logical_bytes=%d wal_bytes=%d sst_bytes=%d write_amp=%.3f\n",
		s.LogicalWriteBytes, s.WALBytes, s.SSTWriteBytes, s.WriteAmp)
	fmt.Printf("flushes=%d compactions=%d flush_ns=%d compaction_ns=%d max_pause_ns=%d stalls=%d stall_ns=%d\n",
		s.Flushes, s.Compactions, s.FlushNanos, s.CompactionNanos, s.MaxPauseNanos, s.StallCount, s.StallNanos)
}
