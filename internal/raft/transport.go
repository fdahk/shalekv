package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

const maxMessageSize = 64 << 20

// ErrTransportClosed 表示 transport 已关闭。
var ErrTransportClosed = errors.New("raft: transport closed")

// TCPTransport 是 Raft 消息的 TCP 传输层。
//
// 帧格式：[4B big-endian payload 长度][JSON Message]。
//
// 坑点：
//   - 同一 peer 的写必须串行，否则两个 goroutine 的帧会交错；
//   - 入站连接也要记录并在 Close 时关闭，否则 accept 协程会永久阻塞；
//   - 没有 TLS/认证，只适合本地实验/受信网络。
type TCPTransport struct {
	id uint64
	ln net.Listener

	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu      sync.Mutex
	peers   map[uint64]string
	conns   map[uint64]*peerConn
	handler func(Message) error

	inMu    sync.Mutex
	inbound map[net.Conn]struct{}
}

// NewTCPTransport 在 listenAddr 上监听；addr 可用 ":0" 让内核分配端口。
func NewTCPTransport(id uint64, listenAddr string) (*TCPTransport, error) {
	if id == 0 {
		return nil, errors.New("raft: transport ID must be non-zero")
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	t := &TCPTransport{
		id:      id,
		ln:      ln,
		done:    make(chan struct{}),
		peers:   make(map[uint64]string),
		conns:   make(map[uint64]*peerConn),
		inbound: make(map[net.Conn]struct{}),
	}
	t.wg.Add(1)
	go t.acceptLoop()
	return t, nil
}

// Addr 返回实际监听地址。
func (t *TCPTransport) Addr() string { return t.ln.Addr().String() }

// SetPeers 设置 peer ID -> address 映射，可包含自己。
func (t *TCPTransport) SetPeers(peers map[uint64]string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers = make(map[uint64]string, len(peers))
	for id, addr := range peers {
		t.peers[id] = addr
	}
}

// SetHandler 设置入站消息处理函数；必须在开始收发前设置。
func (t *TCPTransport) SetHandler(h func(Message) error) {
	t.mu.Lock()
	t.handler = h
	t.mu.Unlock()
}

// Send 把消息发给 msg.To。发给自己的消息直接走本地 handler。
func (t *TCPTransport) Send(msg Message) error {
	select {
	case <-t.done:
		return ErrTransportClosed
	default:
	}
	if msg.To == t.id {
		t.mu.Lock()
		h := t.handler
		t.mu.Unlock()
		if h == nil {
			return errors.New("raft: no local handler")
		}
		return h(msg)
	}

	t.mu.Lock()
	// Close 可能在上面的 done 检查之后把 conns 置空；锁内再检查一次，
	// 避免向 nil map 写入。
	select {
	case <-t.done:
		t.mu.Unlock()
		return ErrTransportClosed
	default:
	}
	addr, ok := t.peers[msg.To]
	pc := t.conns[msg.To]
	if ok && (pc == nil || pc.addr != addr) {
		if pc != nil {
			pc.close()
		}
		pc = &peerConn{addr: addr}
		t.conns[msg.To] = pc
	}
	t.mu.Unlock()
	if !ok {
		return fmt.Errorf("raft: unknown peer %d", msg.To)
	}

	if err := pc.write(msg); err != nil {
		// 连接可能被对端关闭；清掉缓存并重试一次。
		t.mu.Lock()
		if t.conns == nil {
			t.mu.Unlock()
			pc.close()
			return ErrTransportClosed
		}
		if t.conns[msg.To] == pc {
			delete(t.conns, msg.To)
		}
		t.mu.Unlock()
		pc.close()
		pc = &peerConn{addr: addr}
		t.mu.Lock()
		if t.conns == nil {
			t.mu.Unlock()
			return ErrTransportClosed
		}
		t.conns[msg.To] = pc
		t.mu.Unlock()
		if err := pc.write(msg); err != nil {
			return fmt.Errorf("raft: send to %d: %w", msg.To, err)
		}
	}
	return nil
}

// Close 关闭监听、所有入站/出站连接，并等待协程退出。
func (t *TCPTransport) Close() error {
	var err error
	t.closeOnce.Do(func() {
		close(t.done)
		if t.ln != nil {
			err = t.ln.Close()
		}
		t.mu.Lock()
		for _, pc := range t.conns {
			pc.close()
		}
		t.conns = nil
		t.mu.Unlock()

		t.inMu.Lock()
		for c := range t.inbound {
			_ = c.Close()
		}
		t.inbound = nil
		t.inMu.Unlock()
		t.wg.Wait()
	})
	return err
}

func (t *TCPTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			return
		}
		t.inMu.Lock()
		if t.inbound == nil {
			t.inMu.Unlock()
			_ = conn.Close()
			return
		}
		t.inbound[conn] = struct{}{}
		t.inMu.Unlock()

		t.wg.Add(1)
		go t.serveConn(conn)
	}
}

func (t *TCPTransport) serveConn(conn net.Conn) {
	defer t.wg.Done()
	defer func() {
		t.inMu.Lock()
		delete(t.inbound, conn)
		t.inMu.Unlock()
		_ = conn.Close()
	}()

	for {
		msg, err := readMessage(conn)
		if err != nil {
			return
		}
		t.mu.Lock()
		h := t.handler
		t.mu.Unlock()
		if h == nil {
			continue
		}
		if err := h(msg); err != nil {
			return
		}
	}
}

type peerConn struct {
	addr string
	mu   sync.Mutex
	conn net.Conn
}

func (p *peerConn) write(msg Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil {
		conn, err := net.DialTimeout("tcp", p.addr, 2*time.Second)
		if err != nil {
			return err
		}
		p.conn = conn
	}
	_ = p.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if err := writeMessage(p.conn, msg); err != nil {
		_ = p.conn.Close()
		p.conn = nil
		return err
	}
	return nil
}

func (p *peerConn) close() {
	p.mu.Lock()
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}
	p.mu.Unlock()
}

func writeMessage(w io.Writer, msg Message) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if len(payload) == 0 || len(payload) > maxMessageSize {
		return fmt.Errorf("raft: message size %d", len(payload))
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if err := writeFull(w, hdr[:]); err != nil {
		return err
	}
	return writeFull(w, payload)
}

func readMessage(r io.Reader) (Message, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Message{}, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > maxMessageSize {
		return Message{}, fmt.Errorf("raft: invalid message size %d", n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return Message{}, err
	}
	var msg Message
	if err := json.Unmarshal(payload, &msg); err != nil {
		return Message{}, err
	}
	return msg, nil
}

// Driver 把 Raft 的 outbox、Tick 和 TCPTransport 连起来。
//
// 入站消息由 transport 协程调用 Step；出站消息由 Driver 串行发送，
// 避免多个 goroutine 同时写同一个 peer 连接。
type Driver struct {
	node      *Raft
	tr        *TCPTransport
	tickEvery time.Duration

	stop      chan struct{}
	done      chan struct{}
	wake      chan struct{}
	startOnce sync.Once
	stopOnce  sync.Once

	errMu sync.Mutex
	err   error
}

// NewDriver 创建驱动并注册入站 handler；调用 Start 后才开始 Tick/发送。
func NewDriver(node *Raft, tr *TCPTransport, tickEvery time.Duration) *Driver {
	if tickEvery <= 0 {
		tickEvery = time.Millisecond
	}
	d := &Driver{
		node:      node,
		tr:        tr,
		tickEvery: tickEvery,
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
		wake:      make(chan struct{}, 1),
	}
	tr.SetHandler(func(m Message) error {
		err := node.Step(m)
		select {
		case d.wake <- struct{}{}:
		default:
		}
		return err
	})
	return d
}

// Start 启动 Tick 与发送循环。
func (d *Driver) Start() {
	d.startOnce.Do(func() {
		go d.loop()
	})
}

// Stop 停止驱动；transport 由调用方关闭。
func (d *Driver) Stop() {
	d.stopOnce.Do(func() { close(d.stop) })
	<-d.done
}

// Err 返回驱动遇到的第一个发送错误。
func (d *Driver) Err() error {
	d.errMu.Lock()
	defer d.errMu.Unlock()
	return d.err
}

func (d *Driver) loop() {
	defer close(d.done)
	ticker := time.NewTicker(d.tickEvery)
	defer ticker.Stop()
	for {
		select {
		case <-d.stop:
			return
		case <-ticker.C:
			d.node.Tick()
			d.drain()
		case <-d.wake:
			d.drain()
		}
	}
}

func (d *Driver) drain() {
	for _, m := range d.node.ReadMessages() {
		if err := d.tr.Send(m); err != nil {
			if errors.Is(err, ErrTransportClosed) {
				return
			}
			d.errMu.Lock()
			if d.err == nil {
				d.err = err
			}
			d.errMu.Unlock()
		}
	}
}
