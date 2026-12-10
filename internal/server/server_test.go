package server_test

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"shalekv/internal/command"
	"shalekv/internal/resp"
	"shalekv/internal/server"
	"shalekv/internal/storage"
)

func startServer(t *testing.T) string {
	t.Helper()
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
	done := make(chan error, 1)
	go func() { done <- srv.Serve() }()

	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("server close: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("serve did not stop after close")
		}
		if err := db.Close(); err != nil {
			t.Errorf("engine close: %v", err)
		}
	})
	return srv.Addr()
}

type testClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func dial(t *testing.T, addr string) *testClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &testClient{conn: conn, br: bufio.NewReader(conn)}
}

func (c *testClient) send(t *testing.T, args ...string) {
	t.Helper()
	raw := make([][]byte, len(args))
	for i, arg := range args {
		raw[i] = []byte(arg)
	}
	c.sendBytes(t, raw...)
}

func (c *testClient) sendBytes(t *testing.T, args ...[]byte) {
	t.Helper()
	var buf bytes.Buffer
	if err := resp.EncodeCommand(&buf, args...); err != nil {
		t.Fatalf("encode command: %v", err)
	}
	if _, err := c.conn.Write(buf.Bytes()); err != nil {
		t.Fatalf("write command: %v", err)
	}
}

func (c *testClient) recv(t *testing.T) resp.Value {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	v, err := resp.DecodeValue(c.br)
	if err != nil {
		t.Fatalf("decode reply: %v", err)
	}
	return v
}

func (c *testClient) expectEOF(t *testing.T) {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err := c.br.ReadByte()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("read after close = %v, want EOF", err)
	}
}

func TestServerCommands(t *testing.T) {
	addr := startServer(t)
	c := dial(t, addr)

	c.send(t, "PING")
	if v := c.recv(t); v.Type != resp.TypeSimpleString || v.Str != "PONG" {
		t.Fatalf("PING = %#v", v)
	}

	c.send(t, "SET", "k", "v")
	if v := c.recv(t); v.Type != resp.TypeSimpleString || v.Str != "OK" {
		t.Fatalf("SET = %#v", v)
	}

	c.send(t, "GET", "k")
	if v := c.recv(t); v.Type != resp.TypeBulkString || v.Str != "v" {
		t.Fatalf("GET = %#v", v)
	}

	c.send(t, "DEL", "k")
	if v := c.recv(t); v.Type != resp.TypeInteger || v.Int != 1 {
		t.Fatalf("DEL = %#v", v)
	}

	c.send(t, "GET", "k")
	if v := c.recv(t); v.Type != resp.TypeBulkString || !v.Null {
		t.Fatalf("GET missing = %#v", v)
	}
}

func TestServerPipelining(t *testing.T) {
	addr := startServer(t)
	c := dial(t, addr)

	var buf bytes.Buffer
	if err := resp.EncodeCommand(&buf, []byte("SET"), []byte("p"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := resp.EncodeCommand(&buf, []byte("SET"), []byte("q"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := resp.EncodeCommand(&buf, []byte("GET"), []byte("p")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.conn.Write(buf.Bytes()); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		if v := c.recv(t); v.Type != resp.TypeSimpleString || v.Str != "OK" {
			t.Fatalf("pipeline reply %d = %#v", i, v)
		}
	}
	if v := c.recv(t); v.Type != resp.TypeBulkString || v.Str != "1" {
		t.Fatalf("pipeline GET = %#v", v)
	}
}

func TestServerBinarySafe(t *testing.T) {
	addr := startServer(t)
	c := dial(t, addr)

	key := []byte{0, 'k', '\r', '\n'}
	value := []byte{'v', 0, '\r', '\n'}
	c.sendBytes(t, []byte("SET"), key, value)
	if v := c.recv(t); v.Str != "OK" {
		t.Fatalf("SET = %#v", v)
	}
	c.sendBytes(t, []byte("GET"), key)
	if v := c.recv(t); v.Str != string(value) {
		t.Fatalf("GET = %#v, want %q", v, value)
	}
}

func TestServerProtocolError(t *testing.T) {
	addr := startServer(t)
	c := dial(t, addr)

	if _, err := c.conn.Write([]byte("$3\r\nfoo\r\n")); err != nil {
		t.Fatal(err)
	}
	v := c.recv(t)
	if v.Type != resp.TypeError || !strings.Contains(v.Str, "Protocol error") {
		t.Fatalf("protocol error reply = %#v", v)
	}
	c.expectEOF(t)
}

func TestServerQuit(t *testing.T) {
	addr := startServer(t)
	c := dial(t, addr)

	c.send(t, "QUIT")
	if v := c.recv(t); v.Type != resp.TypeSimpleString || v.Str != "OK" {
		t.Fatalf("QUIT = %#v", v)
	}
	c.expectEOF(t)
}

func TestServerCloseUnblocksActiveClient(t *testing.T) {
	db, err := storage.Open(storage.Options{
		Dir:            t.TempDir(),
		MemTableSize:   1 << 20,
		BlockCacheSize: 1 << 20,
		SyncMode:       storage.SyncNever,
	})
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	defer db.Close()

	srv, err := server.New(server.Config{
		Addr:    "127.0.0.1:0",
		Handler: command.NewExecutor(db),
	})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve() }()

	c := dial(t, srv.Addr())
	c.send(t, "PING")
	if v := c.recv(t); v.Str != "PONG" {
		t.Fatalf("PING = %#v", v)
	}

	if err := srv.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after Close")
	}
	c.expectEOF(t)
}

func TestServerConcurrentClients(t *testing.T) {
	addr := startServer(t)
	const clients = 8
	const keysPerClient = 50

	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
			if err != nil {
				errs <- err
				return
			}
			defer conn.Close()
			c := &testClient{conn: conn, br: bufio.NewReader(conn)}
			for j := 0; j < keysPerClient; j++ {
				key := fmt.Appendf(nil, "c%d:k%d", id, j)
				value := fmt.Appendf(nil, "v%d", j)
				var buf bytes.Buffer
				if err := resp.EncodeCommand(&buf, []byte("SET"), key, value); err != nil {
					errs <- err
					return
				}
				if _, err := conn.Write(buf.Bytes()); err != nil {
					errs <- err
					return
				}
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				reply, err := resp.DecodeValue(c.br)
				if err != nil || reply.Str != "OK" {
					errs <- fmt.Errorf("SET %s: %v %#v", key, err, reply)
					return
				}

				buf.Reset()
				if err := resp.EncodeCommand(&buf, []byte("GET"), key); err != nil {
					errs <- err
					return
				}
				if _, err := conn.Write(buf.Bytes()); err != nil {
					errs <- err
					return
				}
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				reply, err = resp.DecodeValue(c.br)
				if err != nil || reply.Str != string(value) {
					errs <- fmt.Errorf("GET %s: %v %#v", key, err, reply)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
