// Command shalekv-bench 用可复现的负载驱动一个运行中的 shalekv RESP 服务，
// 输出吞吐与延迟分位。它只做客户端，不负责启动服务端。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"shalekv/bench/loadgen"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "RESP server address")
	keys := flag.Int("keys", 100_000, "number of distinct keys")
	prefix := flag.String("prefix", "bench:", "key prefix")
	valueSize := flag.Int("value-size", 100, "value size in bytes")
	concurrency := flag.Int("concurrency", 16, "number of connections")
	duration := flag.Duration("duration", 5*time.Second, "measured run duration")
	readRatio := flag.Float64("read-ratio", 0.5, "fraction of GET operations in [0,1]")
	dist := flag.String("dist", "uniform", "key distribution: uniform|zipf")
	dialTimeout := flag.Duration("dial-timeout", 3*time.Second, "connection timeout")
	jsonOut := flag.Bool("json", false, "print raw JSON instead of a human summary")
	flag.Parse()

	if flag.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "unexpected arguments: %v\n", flag.Args())
		os.Exit(2)
	}

	w := loadgen.Workload{
		Addr:         *addr,
		Keys:         *keys,
		KeyPrefix:    *prefix,
		ValueSize:    *valueSize,
		Concurrency:  *concurrency,
		Duration:     *duration,
		Distribution: *dist,
		ReadRatio:    *readRatio,
		DialTimeout:  *dialTimeout,
	}
	res, err := loadgen.Run(context.Background(), w)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(res); err != nil {
			fmt.Fprintln(os.Stderr, "bench: encode:", err)
			os.Exit(1)
		}
	} else {
		fmt.Printf("addr=%s dist=%s read_ratio=%.2f concurrency=%d keys=%d value_size=%d duration=%s\n",
			w.Addr, w.Distribution, w.ReadRatio, w.Concurrency, w.Keys, w.ValueSize, w.Duration)
		fmt.Printf("ops=%d reads=%d writes=%d misses=%d errors=%d\n",
			res.Ops, res.Reads, res.Writes, res.Misses, res.Errors)
		fmt.Printf("throughput=%.0f ops/s elapsed=%.2fs\n", res.Throughput, res.ElapsedMS/1000)
		fmt.Printf("p50=%s p99=%s p999=%s\n",
			micros(res.P50US), micros(res.P99US), micros(res.P999US))
	}

	if res.Errors > 0 {
		fmt.Fprintf(os.Stderr, "bench: %d error replies; result is not a clean run\n", res.Errors)
		os.Exit(1)
	}
}

func micros(v float64) time.Duration {
	return time.Duration(v * float64(time.Microsecond))
}
