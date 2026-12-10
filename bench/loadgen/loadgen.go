// Package loadgen 实现 shalekv 自研的负载生成器。
//
// 它用固定数量的连接驱动 RESP 服务，支持均匀/Zipf key 分布、可配置读写比例
// 与 value 大小，输出吞吐和 P50/P99/P999 延迟。error 回复与 GET miss 分开
// 计数，避免“看起来 0 错误、其实全是 miss”的假健康结果。
package loadgen

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"sort"
	"strconv"
	"sync"
	"time"

	"shalekv/internal/resp"
)

// Workload 描述一次可复现的实验。
type Workload struct {
	Addr         string
	Keys         int
	KeyPrefix    string
	ValueSize    int
	Concurrency  int
	Duration     time.Duration
	Distribution string  // 取值："uniform" 或 "zipf"
	ReadRatio    float64 // 0 表示只写，1 表示只读
	DialTimeout  time.Duration
}

// Result 是一行报告背后的原始计数器集合。
type Result struct {
	Ops        uint64  `json:"ops"`
	Reads      uint64  `json:"reads"`
	Writes     uint64  `json:"writes"`
	Misses     uint64  `json:"misses"`
	Errors     uint64  `json:"errors"`
	ElapsedMS  float64 `json:"elapsed_ms"`
	Throughput float64 `json:"throughput_ops_per_sec"`
	P50US      float64 `json:"p50_us"`
	P99US      float64 `json:"p99_us"`
	P999US     float64 `json:"p999_us"`
}

func (w Workload) withDefaults() (Workload, error) {
	if w.Addr == "" {
		return w, errors.New("loadgen: empty address")
	}
	if w.Keys <= 0 {
		w.Keys = 100_000
	}
	if w.ValueSize < 0 {
		return w, errors.New("loadgen: negative value size")
	}
	if w.Concurrency <= 0 {
		w.Concurrency = 1
	}
	if w.Duration <= 0 {
		w.Duration = 10 * time.Second
	}
	if w.DialTimeout <= 0 {
		w.DialTimeout = 3 * time.Second
	}
	if w.KeyPrefix == "" {
		w.KeyPrefix = "bench:"
	}
	switch w.Distribution {
	case "", "uniform":
		w.Distribution = "uniform"
	case "zipf":
		if w.Keys < 2 {
			return w, errors.New("loadgen: zipf requires at least 2 keys")
		}
	default:
		return w, fmt.Errorf("loadgen: unknown distribution %q", w.Distribution)
	}
	if w.ReadRatio < 0 || w.ReadRatio > 1 || math.IsNaN(w.ReadRatio) {
		return w, errors.New("loadgen: read ratio must be in [0, 1]")
	}
	return w, nil
}

// Run 执行 w，直到时长耗尽或 ctx 被取消。连接/协议错误会中止整轮实验；
// 服务端返回的 error 回复只计入 Errors，不中止，便于报告真实错误率。
func Run(ctx context.Context, w Workload) (Result, error) {
	var err error
	w, err = w.withDefaults()
	if err != nil {
		return Result{}, err
	}

	runCtx, cancel := context.WithTimeout(ctx, w.Duration)
	defer cancel()
	// 任一 worker 连接失败就取消其他 worker：否则一轮坏掉的实验还要
	// 空等到 duration 结束，既浪费时间又会产出误导性数据。
	runCtx, cancelOnError := context.WithCancel(runCtx)
	defer cancelOnError()

	type workerResult struct {
		result
		err error
	}
	results := make([]workerResult, w.Concurrency)
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < w.Concurrency; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			results[id].result, results[id].err = runWorker(runCtx, w, id)
			if results[id].err != nil {
				cancelOnError()
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	for _, r := range results {
		if r.err != nil {
			return Result{}, r.err
		}
	}

	var out Result
	var latencies []time.Duration
	for _, r := range results {
		out.Ops += r.ops
		out.Reads += r.reads
		out.Writes += r.writes
		out.Misses += r.misses
		out.Errors += r.errors
		if len(r.latencies) > 0 {
			latencies = append(latencies, r.latencies...)
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	out.ElapsedMS = float64(elapsed.Microseconds()) / 1000
	if elapsed > 0 {
		out.Throughput = float64(out.Ops) / elapsed.Seconds()
	}
	out.P50US = durationUS(percentile(latencies, 0.50))
	out.P99US = durationUS(percentile(latencies, 0.99))
	out.P999US = durationUS(percentile(latencies, 0.999))
	return out, nil
}

type result struct {
	ops       uint64
	reads     uint64
	writes    uint64
	misses    uint64
	errors    uint64
	latencies []time.Duration
}

func runWorker(ctx context.Context, w Workload, id int) (result, error) {
	var out result
	conn, br, bw, err := dial(w)
	if err != nil {
		return out, err
	}
	defer conn.Close()
	// 取消时主动关闭连接，把阻塞在 read/write 上的 worker 立刻唤醒；
	// 只靠 ctx 检查无法打断已经进入系统调用的读。
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	_ = conn.SetDeadline(time.Now().Add(w.DialTimeout))
	if err := ping(br, bw); err != nil {
		return out, fmt.Errorf("loadgen: ping: %w", err)
	}
	_ = conn.SetDeadline(time.Now().Add(w.Duration + 5*time.Second))

	rng := rand.New(rand.NewPCG(uint64(id)+1, uint64(time.Now().UnixNano())))
	var zipf *rand.Zipf
	if w.Distribution == "zipf" {
		zipf = rand.NewZipf(rng, 1.2, 1, uint64(w.Keys-1))
	}
	value := bytes.Repeat([]byte{'v'}, w.ValueSize)
	key := make([]byte, 0, len(w.KeyPrefix)+20)
	key = append(key, w.KeyPrefix...)

	for {
		if ctx.Err() != nil {
			return out, nil
		}
		n := rng.IntN(w.Keys)
		if zipf != nil {
			n = int(zipf.Uint64())
		}
		key = key[:len(w.KeyPrefix)]
		key = strconv.AppendInt(key, int64(n), 10)

		start := time.Now()
		isRead := rng.Float64() < w.ReadRatio
		if isRead {
			err = resp.EncodeCommand(bw, []byte("GET"), key)
			if err == nil {
				err = bw.Flush()
			}
			if err == nil {
				var reply resp.Value
				reply, err = resp.DecodeValue(br)
				if err == nil {
					switch {
					case reply.Type == resp.TypeError:
						out.errors++
					case reply.Type == resp.TypeBulkString && reply.Null:
						out.misses++
					case reply.Type != resp.TypeBulkString:
						out.errors++
					}
				}
			}
		} else {
			err = resp.EncodeCommand(bw, []byte("SET"), key, value)
			if err == nil {
				err = bw.Flush()
			}
			if err == nil {
				var reply resp.Value
				reply, err = resp.DecodeValue(br)
				if err == nil && (reply.Type != resp.TypeSimpleString || reply.Str != "OK") {
					out.errors++
				}
			}
		}
		latency := time.Since(start)
		if err != nil {
			if ctx.Err() != nil {
				return out, nil
			}
			return out, fmt.Errorf("loadgen: worker %d: %w", id, err)
		}
		out.ops++
		if isRead {
			out.reads++
		} else {
			out.writes++
		}
		out.latencies = append(out.latencies, latency)
	}
}

func dial(w Workload) (net.Conn, *bufio.Reader, *bufio.Writer, error) {
	conn, err := net.DialTimeout("tcp", w.Addr, w.DialTimeout)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("loadgen: dial %s: %w", w.Addr, err)
	}
	return conn, bufio.NewReaderSize(conn, 64<<10), bufio.NewWriterSize(conn, 64<<10), nil
}

func ping(br *bufio.Reader, bw *bufio.Writer) error {
	if err := resp.EncodeCommand(bw, []byte("PING")); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	v, err := resp.DecodeValue(br)
	if err != nil {
		return err
	}
	if v.Type != resp.TypeSimpleString || v.Str != "PONG" {
		return fmt.Errorf("unexpected PING reply: %#v", v)
	}
	return nil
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

func durationUS(d time.Duration) float64 {
	return float64(d.Microseconds())
}
