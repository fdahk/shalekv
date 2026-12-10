package loadgen_test

import (
	"context"
	"testing"
	"time"

	"shalekv/bench/loadgen"
	"shalekv/internal/command"
	"shalekv/internal/server"
	"shalekv/internal/storage"
)

func TestRunAgainstServer(t *testing.T) {
	db, err := storage.Open(storage.Options{
		Dir:            t.TempDir(),
		MemTableSize:   1 << 20,
		BlockCacheSize: 1 << 20,
		SyncMode:       storage.SyncNever,
	})
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	srv, err := server.New(server.Config{
		Addr:    "127.0.0.1:0",
		Handler: command.NewExecutor(db),
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("new server: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = db.Close()
	})

	res, err := loadgen.Run(context.Background(), loadgen.Workload{
		Addr:         srv.Addr(),
		Keys:         200,
		ValueSize:    16,
		Concurrency:  4,
		Duration:     300 * time.Millisecond,
		Distribution: "uniform",
		ReadRatio:    0.5,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Ops == 0 {
		t.Fatal("no operations completed")
	}
	if res.Errors != 0 {
		t.Fatalf("error replies = %d, want 0", res.Errors)
	}
	if res.Reads == 0 || res.Writes == 0 {
		t.Fatalf("reads/writes = %d/%d, want both non-zero", res.Reads, res.Writes)
	}
	if res.P99US <= 0 || res.P999US < res.P99US || res.P50US > res.P99US {
		t.Fatalf("latency percentiles = p50 %v p99 %v p999 %v", res.P50US, res.P99US, res.P999US)
	}
	if res.Throughput <= 0 {
		t.Fatalf("throughput = %v", res.Throughput)
	}
}
