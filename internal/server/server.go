// Package server 负责 shalekv 的网络侧：监听、连接生命周期、RESP 分帧与命令分发。
//
// 本包刻意不感知存储与命令语义，只把 internal/resp 接到 command.Handler。
// M1a 采用“每连接一个 goroutine”的基线模型；M2 再评估事件循环/多 reactor
// 是否值得，避免过早优化把协议层复杂化。
package server

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	"shalekv/internal/command"
	"shalekv/internal/resp"
)

// Config 是服务端的静态配置。
type Config struct {
	// Addr 是 TCP 监听地址，例如 ":6379"。
	Addr string
	// Handler 执行解码后的命令。
	Handler command.Handler
}

// Server 是一个 RESP 服务端。零值不可用，必须通过 New 创建。
type Server struct {
	cfg       Config
	ln        net.Listener
	connsMu   sync.Mutex
	conns     map[net.Conn]struct{}
	wg        sync.WaitGroup
	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

// New 校验 cfg 并绑定监听地址。
// 设计点：在构造函数里 Listen，端口冲突会在启动阶段立即暴露；测试传 ":0"
// 时可以通过 Addr() 拿到内核分配的真实端口。
func New(cfg Config) (*Server, error) {
	if cfg.Handler == nil {
		return nil, errors.New("server: nil command handler")
	}
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:6379"
	}
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("server: listen %s: %w", cfg.Addr, err)
	}
	return &Server{
		cfg:   cfg,
		ln:    ln,
		conns: make(map[net.Conn]struct{}),
	}, nil
}

// Addr 返回实际绑定的监听地址；测试里用 ":0" 时靠它拿到真实端口。
func (s *Server) Addr() string {
	return s.ln.Addr().String()
}

// Serve 接受连接，直到 Close 被调用。
func (s *Server) Serve() error {
	if s.closed.Load() {
		return errors.New("server: closed")
	}
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("server: accept: %w", err)
		}

		s.connsMu.Lock()
		if s.closed.Load() {
			s.connsMu.Unlock()
			_ = conn.Close()
			return nil
		}
		// 必须在把连接放进 map 之前 Add：Close 通过 connsMu 收集连接并等待
		// 这个计数器，不能出现“map 里已有连接、但 WaitGroup 还是 0”的窗口，
		// 否则 Close 可能提前返回，留下未退出的处理协程。
		s.wg.Add(1)
		s.conns[conn] = struct{}{}
		s.connsMu.Unlock()

		go s.serveConn(conn)
	}
}

func (s *Server) serveConn(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.connsMu.Lock()
		delete(s.conns, conn)
		s.connsMu.Unlock()
		_ = conn.Close()
	}()

	// 每个连接独立缓冲：16KiB 足以覆盖普通命令；更大的 bulk 会由 resp
	// 按长度直接读 socket，不会被 bufio 缓冲区限制。
	br := bufio.NewReaderSize(conn, 16<<10)
	bw := bufio.NewWriterSize(conn, 16<<10)

	for {
		cmd, err := resp.DecodeCommand(br)
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				// 协议流已经无法可靠对齐，回复错误后必须关闭连接；
				// 继续读下去只会把后续字节误解析成新命令。
				msg := strings.TrimPrefix(err.Error(), "resp: protocol error: ")
				_ = resp.Encode(bw, resp.Err("ERR Protocol error: "+msg))
				_ = bw.Flush()
			}
			return
		}

		if strings.EqualFold(string(cmd[0]), command.CmdQuit) {
			_ = resp.Encode(bw, resp.Simple("OK"))
			_ = bw.Flush()
			return
		}

		req := command.Request{
			Name: strings.ToUpper(string(cmd[0])),
			Args: cmd[1:],
		}
		reply := s.cfg.Handler.Execute(req)
		if err := resp.Encode(bw, reply); err != nil {
			return
		}
		// M1a 每条命令立即 Flush：客户端可能在发完一条命令后等待回复，
		// 如果为了 pipeline 攒批而延迟 flush，半包场景会互相等待。
		// M2 可以改为“读缓冲区为空时 flush”，再压测 pipeline 收益。
		if err := bw.Flush(); err != nil {
			return
		}
	}
}

// Close 停止监听、关闭活跃连接并等待处理协程退出；重复调用安全。
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.closeErr = s.ln.Close()

		s.connsMu.Lock()
		conns := make([]net.Conn, 0, len(s.conns))
		for conn := range s.conns {
			conns = append(conns, conn)
		}
		s.connsMu.Unlock()

		// 先关闭连接再 Wait：serveConn 阻塞在 Read 上，只有 Close 连接
		// 才能把它唤醒并退出。关闭时不要持有 connsMu，避免与 serveConn
		// 的清理路径互相等待。
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	s.wg.Wait()
	return s.closeErr
}
