// Command compare 用同一套嵌入式 KV 负载对比 shalekv LSM、bbolt（B+树）
// 与 Badger（LSM），让第一份对比报告衡量引擎本身，而不是 RESP 网络栈。
//
// 这里故意做成独立 Go module：核心 shalekv module 保持零第三方引擎依赖，
// 只有这个 bench module import bbolt/Badger。约束是“内核自研”，不是
// “连对照引擎都不能下载”。
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
	bolt "go.etcd.io/bbolt"
	"shalekv/internal/storage"
)

var (
	errMiss    = errors.New("key not found")
	errUnknown = errors.New("unknown engine")
	bucket     = []byte("bench")
)

type engine interface {
	Name() string
	Open(dir string, sync bool) error
	Put(key, value []byte) error
	Get(key []byte) ([]byte, error)
	Close() error
}

// Phase 是一个测量阶段的原始结果。
type Phase struct {
	Ops        uint64  `json:"ops"`
	Throughput float64 `json:"throughput_ops_per_sec"`
	P50US      float64 `json:"p50_us"`
	P99US      float64 `json:"p99_us"`
	P999US     float64 `json:"p999_us"`
	Misses     uint64  `json:"misses"`
}

// Run 是“一个引擎 + 一种持久化配置”的一次运行结果。
type Run struct {
	Engine     string  `json:"engine"`
	Sync       bool    `json:"sync"`
	PreloadMS  float64 `json:"preload_ms"`
	Write      Phase   `json:"write"`
	Read       Phase   `json:"read"`
	DiskBytes  int64   `json:"disk_bytes"`
	DiskNote   string  `json:"disk_note"`
	EngineNote string  `json:"engine_note"`
}

func main() {
	enginesFlag := flag.String("engines", "lsm,bbolt,badger", "comma-separated engines: lsm,bbolt,badger")
	keys := flag.Int("keys", 100_000, "distinct keys preloaded before measurement")
	ops := flag.Int("ops", 100_000, "measured ops for no-sync runs")
	syncOps := flag.Int("sync-ops", 5_000, "measured ops for fsync runs")
	valueSize := flag.Int("value-size", 100, "value size in bytes")
	syncFlag := flag.String("sync", "both", "durability modes: none|always|both")
	baseDir := flag.String("dir", "/tmp/shalekv-compare", "scratch directory")
	jsonOut := flag.Bool("json", false, "print raw JSON")
	keep := flag.Bool("keep", false, "keep scratch databases")
	flag.Parse()

	if flag.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "unexpected arguments: %v\n", flag.Args())
		os.Exit(2)
	}
	if *keys <= 0 || *ops <= 0 || *syncOps <= 0 || *valueSize < 0 {
		fmt.Fprintln(os.Stderr, "keys, ops and sync-ops must be positive; value-size must be non-negative")
		os.Exit(2)
	}
	syncModes, err := parseSyncModes(*syncFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	engines, err := buildEngines(*enginesFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	keySet := make([][]byte, *keys)
	for i := range keySet {
		keySet[i] = fmt.Appendf(nil, "key:%08d", i)
	}
	value := bytes.Repeat([]byte{'v'}, *valueSize)

	var runs []Run
	for _, eng := range engines {
		for _, sync := range syncModes {
			run, err := runOnce(eng, keySet, value, *ops, *syncOps, sync, *baseDir, *keep)
			if err != nil {
				fmt.Fprintf(os.Stderr, "compare: %s sync=%v: %v\n", eng.Name(), sync, err)
				os.Exit(1)
			}
			runs = append(runs, run)
		}
	}

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(runs); err != nil {
			fmt.Fprintln(os.Stderr, "compare: encode:", err)
			os.Exit(1)
		}
		return
	}
	printRuns(runs)
}

func parseSyncModes(s string) ([]bool, error) {
	switch s {
	case "none":
		return []bool{false}, nil
	case "always":
		return []bool{true}, nil
	case "both":
		return []bool{false, true}, nil
	default:
		return nil, fmt.Errorf("unknown sync mode %q (want none|always|both)", s)
	}
}

func buildEngines(s string) ([]engine, error) {
	var out []engine
	for _, name := range splitCSV(s) {
		switch name {
		case "lsm":
			out = append(out, &lsmEngine{})
		case "bbolt":
			out = append(out, &bboltEngine{})
		case "badger":
			out = append(out, &badgerEngine{})
		default:
			return nil, fmt.Errorf("%w: %q", errUnknown, name)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no engines selected")
	}
	return out, nil
}

func splitCSV(s string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == ',' {
			if i > start {
				out = append(out, s[start:i])
			}
			start = i + 1
		}
	}
	return out
}

func runOnce(eng engine, keys [][]byte, value []byte, ops, syncOps int, sync bool, baseDir string, keep bool) (Run, error) {
	dir := filepath.Join(baseDir, fmt.Sprintf("%s-sync-%v", eng.Name(), sync))
	if err := os.RemoveAll(dir); err != nil {
		return Run{}, err
	}

	// 先关闭 sync 预加载全部 key：读阶段因此不会 miss，且每个引擎的测量
	// 起点是同一份数据集。预加载不计时，避免把建库成本混进稳态吞吐。
	if err := eng.Open(dir, false); err != nil {
		return Run{}, err
	}
	preloadStart := time.Now()
	for _, key := range keys {
		if err := eng.Put(key, value); err != nil {
			_ = eng.Close()
			return Run{}, fmt.Errorf("preload: %w", err)
		}
	}
	preloadDur := time.Since(preloadStart)
	if err := eng.Close(); err != nil {
		return Run{}, err
	}

	if err := eng.Open(dir, sync); err != nil {
		return Run{}, err
	}
	n := ops
	if sync {
		n = syncOps
	}
	writePhase, err := runWrite(eng, keys, value, n)
	if err != nil {
		_ = eng.Close()
		return Run{}, fmt.Errorf("write phase: %w", err)
	}
	readPhase, err := runRead(eng, keys, n)
	if err != nil {
		_ = eng.Close()
		return Run{}, fmt.Errorf("read phase: %w", err)
	}
	if err := eng.Close(); err != nil {
		return Run{}, err
	}

	run := Run{
		Engine:    eng.Name(),
		Sync:      sync,
		PreloadMS: float64(preloadDur.Microseconds()) / 1000,
		Write:     writePhase,
		Read:      readPhase,
		DiskBytes: dirSize(dir),
		DiskNote:  "sum of logical file sizes; sparse/preallocated files may overstate usage",
	}
	switch eng.Name() {
	case "lsm":
		run.EngineNote = "memtable 4MiB, block cache 8MiB, sync=never|always"
	case "bbolt":
		run.EngineNote = "single-writer B+tree, one transaction per op, NoSync=!sync"
	case "badger":
		run.EngineNote = "Badger default-ish: memtable 4MiB, vlog 16MiB, value threshold 64KiB (100B values stay in LSM), conflicts off, compression none"
		run.DiskNote = "sum of logical file sizes; Badger value-log preallocation may overstate usage"
	}
	if !keep {
		if err := os.RemoveAll(dir); err != nil {
			return Run{}, err
		}
	}
	return run, nil
}

func runWrite(eng engine, keys [][]byte, value []byte, ops int) (Phase, error) {
	rng := rand.New(rand.NewPCG(1, 2))
	latencies := make([]time.Duration, 0, ops)
	startAll := time.Now()
	for i := 0; i < ops; i++ {
		key := keys[rng.IntN(len(keys))]
		start := time.Now()
		if err := eng.Put(key, value); err != nil {
			return Phase{}, err
		}
		latencies = append(latencies, time.Since(start))
	}
	return makePhase(ops, time.Since(startAll), latencies, 0), nil
}

func runRead(eng engine, keys [][]byte, ops int) (Phase, error) {
	rng := rand.New(rand.NewPCG(3, 4))
	latencies := make([]time.Duration, 0, ops)
	var misses uint64
	startAll := time.Now()
	for i := 0; i < ops; i++ {
		key := keys[rng.IntN(len(keys))]
		start := time.Now()
		_, err := eng.Get(key)
		if errors.Is(err, errMiss) {
			misses++
		} else if err != nil {
			return Phase{}, err
		}
		latencies = append(latencies, time.Since(start))
	}
	return makePhase(ops, time.Since(startAll), latencies, misses), nil
}

func makePhase(ops int, elapsed time.Duration, latencies []time.Duration, misses uint64) Phase {
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p := Phase{
		Ops:    uint64(ops),
		Misses: misses,
		P50US:  durationUS(percentile(latencies, 0.50)),
		P99US:  durationUS(percentile(latencies, 0.99)),
		P999US: durationUS(percentile(latencies, 0.999)),
	}
	if elapsed > 0 {
		p.Throughput = float64(ops) / elapsed.Seconds()
	}
	return p
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func durationUS(d time.Duration) float64 { return float64(d.Microseconds()) }

func dirSize(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func printRuns(runs []Run) {
	fmt.Printf("%-6s %-6s %-5s %8s %12s %10s %10s %10s %10s %8s\n",
		"engine", "sync", "phase", "ops", "ops/s", "p50", "p99", "p999", "misses", "disk")
	for _, r := range runs {
		printPhase(r, "write", r.Write)
		printPhase(r, "read", r.Read)
	}
}

func printPhase(r Run, phase string, p Phase) {
	fmt.Printf("%-6s %-6v %-5s %8d %12.0f %10s %10s %10s %10d %8s\n",
		r.Engine, r.Sync, phase, p.Ops, p.Throughput,
		micros(p.P50US), micros(p.P99US), micros(p.P999US), p.Misses,
		fmt.Sprintf("%.1fMiB", float64(r.DiskBytes)/(1<<20)))
}

func micros(v float64) time.Duration {
	return time.Duration(v * float64(time.Microsecond))
}

type lsmEngine struct {
	db *storage.Engine
}

func (e *lsmEngine) Name() string { return "lsm" }

func (e *lsmEngine) Open(dir string, sync bool) error {
	mode := storage.SyncNever
	if sync {
		mode = storage.SyncAlways
	}
	db, err := storage.Open(storage.Options{
		Dir:            dir,
		MemTableSize:   4 << 20,
		BlockCacheSize: 8 << 20,
		SyncMode:       mode,
		SyncInterval:   time.Second,
	})
	if err != nil {
		return err
	}
	e.db = db
	return nil
}

func (e *lsmEngine) Put(key, value []byte) error { return e.db.Put(key, value) }

func (e *lsmEngine) Get(key []byte) ([]byte, error) { return e.db.Get(key) }

func (e *lsmEngine) Close() error {
	if e.db == nil {
		return nil
	}
	err := e.db.Close()
	e.db = nil
	return err
}

type bboltEngine struct {
	db *bolt.DB
}

func (e *bboltEngine) Name() string { return "bbolt" }

func (e *bboltEngine) Open(dir string, sync bool) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	db, err := bolt.Open(filepath.Join(dir, "bench.db"), 0o600, &bolt.Options{
		NoSync:     !sync,
		NoGrowSync: !sync,
		Timeout:    2 * time.Second,
	})
	if err != nil {
		return err
	}
	e.db = db
	return db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(bucket)
		return err
	})
}

func (e *bboltEngine) Put(key, value []byte) error {
	return e.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucket).Put(key, value)
	})
}

func (e *bboltEngine) Get(key []byte) ([]byte, error) {
	var out []byte
	err := e.db.View(func(tx *bolt.Tx) error {
		v := tx.Bucket(bucket).Get(key)
		if v == nil {
			return errMiss
		}
		out = append(out, v...)
		return nil
	})
	return out, err
}

func (e *bboltEngine) Close() error {
	if e.db == nil {
		return nil
	}
	err := e.db.Close()
	e.db = nil
	return err
}

type badgerEngine struct {
	db *badger.DB
}

func (e *badgerEngine) Name() string { return "badger" }

func (e *badgerEngine) Open(dir string, sync bool) error {
	opts := badger.DefaultOptions(dir).
		WithLogger(nil).
		WithSyncWrites(sync).
		WithDetectConflicts(false).
		WithNumVersionsToKeep(1).
		WithCompression(options.None).
		WithMemTableSize(4 << 20).
		WithValueThreshold(64 << 10).
		WithValueLogFileSize(16 << 20)
	db, err := badger.Open(opts)
	if err != nil {
		return err
	}
	e.db = db
	return nil
}

func (e *badgerEngine) Put(key, value []byte) error {
	return e.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, value)
	})
}

func (e *badgerEngine) Get(key []byte) ([]byte, error) {
	var out []byte
	err := e.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return errMiss
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			out = append(out, val...)
			return nil
		})
	})
	return out, err
}

func (e *badgerEngine) Close() error {
	if e.db == nil {
		return nil
	}
	err := e.db.Close()
	e.db = nil
	return err
}
