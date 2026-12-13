package main

import (
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"shalekv/internal/command"
	"shalekv/internal/raft"
	"shalekv/internal/raftkv"
	"shalekv/internal/server"
	"shalekv/internal/storage"
)

// raftServeOptions 是多节点 Raft 模式的启动参数。
type raftServeOptions struct {
	ID                uint64
	Listen            string
	Peers             string
	Dir               string
	DataDir           string
	Tick              time.Duration
	SnapshotThreshold uint64
}

// serve 是单机模式：RESP 命令直接落到本地引擎。
func serve(db *storage.Engine, addr string) error {
	return serveHandler(command.NewExecutor(db), addr)
}

// serveHandler 在 addr 上启动 RESP 服务，阻塞到 SIGINT/SIGTERM 或监听器致命错误。
func serveHandler(handler command.Handler, addr string) error {
	srv, err := server.New(server.Config{Addr: addr, Handler: handler})
	if err != nil {
		return err
	}
	fmt.Printf("shalekv RESP server listening on %s\n", srv.Addr())

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve() }()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	select {
	case err := <-errCh:
		return err
	case sig := <-sigCh:
		fmt.Printf("received %s, shutting down\n", sig)
		if err := srv.Close(); err != nil {
			return err
		}
		return <-errCh
	}
}

// serveRaft 启动 Raft 模式：
//   - 本地引擎作为状态机；
//   - Raft 日志/HardState 单独存储；
//   - TCP transport + Driver 负责跨节点复制；
//   - RESP 命令走 command.RaftExecutor。
func serveRaft(db *storage.Engine, addr string, opts raftServeOptions) (err error) {
	if opts.ID == 0 {
		return fmt.Errorf("raft: node ID must be non-zero")
	}
	if opts.Tick <= 0 {
		opts.Tick = 50 * time.Millisecond
	}
	peers, ids, err := parseRaftPeers(opts.Peers, opts.ID, opts.Listen)
	if err != nil {
		return err
	}
	listen := opts.Listen
	if listen == "" {
		listen = peers[opts.ID]
	}
	if listen == "" {
		return fmt.Errorf("raft: empty listen address for node %d", opts.ID)
	}
	dir := opts.Dir
	if dir == "" {
		dataDir := opts.DataDir
		if dataDir == "" {
			dataDir = "data"
		}
		dir = filepath.Join(dataDir, "raft")
	}

	st, err := raft.OpenStorage(dir)
	if err != nil {
		return err
	}
	kv, err := raftkv.New(db, raft.Config{
		ID:                opts.ID,
		Peers:             ids,
		ElectionTick:      20,
		HeartbeatTick:     2,
		SnapshotThreshold: opts.SnapshotThreshold,
	}, st, 5*time.Second)
	if err != nil {
		_ = st.Close()
		return err
	}
	tr, err := raft.NewTCPTransport(opts.ID, listen)
	if err != nil {
		_ = kv.Close()
		_ = st.Close()
		return err
	}
	tr.SetPeers(peers)
	driver := raft.NewDriver(kv.Node(), tr, opts.Tick)
	driver.Start()

	// 关闭顺序：先停驱动/网络，再停 Raft，最后关 Raft 存储。
	// 本地引擎由 main 的 defer 关闭，保证 RESP 服务先退出。
	defer func() {
		driver.Stop()
		_ = tr.Close()
		_ = kv.Close()
		_ = st.Close()
	}()

	fmt.Printf("raft node %d listening %s, peers %v, state dir %s\n", opts.ID, tr.Addr(), ids, dir)
	return serveHandler(command.NewRaftExecutor(kv), addr)
}

// parseRaftPeers 解析 "1=127.0.0.1:7001,2=127.0.0.1:7002"。
// 若 spec 为空，则用 selfAddr 构造单节点；若 self 不在 spec 中，补上 selfAddr。
func parseRaftPeers(spec string, self uint64, selfAddr string) (map[uint64]string, []uint64, error) {
	if self == 0 {
		return nil, nil, fmt.Errorf("raft: node ID must be non-zero")
	}
	peers := make(map[uint64]string)
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, nil, fmt.Errorf("raft: bad peer %q, want id=addr", part)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(kv[0]), 10, 64)
		if err != nil || id == 0 {
			return nil, nil, fmt.Errorf("raft: bad peer id %q", kv[0])
		}
		peerAddr := strings.TrimSpace(kv[1])
		if peerAddr == "" {
			return nil, nil, fmt.Errorf("raft: empty address for peer %d", id)
		}
		if _, exists := peers[id]; exists {
			return nil, nil, fmt.Errorf("raft: duplicate peer %d", id)
		}
		peers[id] = peerAddr
	}
	if _, ok := peers[self]; !ok {
		if selfAddr == "" {
			return nil, nil, fmt.Errorf("raft: self %d missing from peers and -raft-listen is empty", self)
		}
		peers[self] = selfAddr
	}
	ids := make([]uint64, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return peers, ids, nil
}
