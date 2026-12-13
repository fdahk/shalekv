package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
)

func sampleMessage() Message {
	return Message{
		Type:     MsgAppend,
		From:     1,
		To:       2,
		Term:     3,
		LogIndex: 4,
		LogTerm:  5,
		Entries: []LogEntry{{
			Term: 3, Index: 4, Type: EntryNormal, Data: []byte{0, 1, 2, 0xff},
		}},
		Commit:  6,
		Success: true,
	}
}

func TestMessageFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	want := sampleMessage()
	if err := writeMessage(&buf, want); err != nil {
		t.Fatal(err)
	}
	got, err := readMessage(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}
}

func TestReadMessageRejectsBadSize(t *testing.T) {
	var zero [4]byte
	if _, err := readMessage(bytes.NewReader(zero[:])); err == nil {
		t.Fatal("zero length accepted")
	}
	binary.BigEndian.PutUint32(zero[:], maxMessageSize+1)
	if _, err := readMessage(bytes.NewReader(zero[:])); err == nil {
		t.Fatal("oversize accepted")
	}
	var truncated [2]byte
	if _, err := readMessage(bytes.NewReader(truncated[:])); err == nil {
		t.Fatal("truncated header accepted")
	}
	frame := make([]byte, 4+3)
	binary.BigEndian.PutUint32(frame[:4], 10)
	if _, err := readMessage(bytes.NewReader(frame)); err == nil {
		t.Fatal("truncated payload accepted")
	}
}

func TestTCPTransportSendReceive(t *testing.T) {
	tr1, err := NewTCPTransport(1, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tr2, err := NewTCPTransport(2, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tr1.Close()
	defer tr2.Close()

	tr1.SetPeers(map[uint64]string{2: tr2.Addr()})
	tr2.SetPeers(map[uint64]string{1: tr1.Addr()})
	gotCh := make(chan Message, 4)
	tr2.SetHandler(func(m Message) error {
		gotCh <- m
		return nil
	})
	localCh := make(chan Message, 4)
	tr1.SetHandler(func(m Message) error {
		localCh <- m
		return nil
	})

	want := sampleMessage()
	if err := tr1.Send(want); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-gotCh:
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("received %+v, want %+v", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for message")
	}

	// 发给自己走本地 handler。
	local := want
	local.To = 1
	if err := tr1.Send(local); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-localCh:
		if !reflect.DeepEqual(got, local) {
			t.Fatalf("local received %+v, want %+v", got, local)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for local message")
	}
}

func TestTCPTransportConcurrentSend(t *testing.T) {
	tr1, err := NewTCPTransport(1, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tr2, err := NewTCPTransport(2, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tr1.Close()
	defer tr2.Close()
	tr1.SetPeers(map[uint64]string{2: tr2.Addr()})

	const workers, each = 4, 20
	gotCh := make(chan Message, workers*each)
	tr2.SetHandler(func(m Message) error {
		gotCh <- m
		return nil
	})

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(base uint64) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				msg := Message{Type: MsgAppend, From: 1, To: 2, Term: 1, LogIndex: base + uint64(i)}
				if err := tr1.Send(msg); err != nil {
					t.Errorf("send: %v", err)
					return
				}
			}
		}(uint64(w * each))
	}
	wg.Wait()

	seen := make(map[uint64]bool, workers*each)
	for i := 0; i < workers*each; i++ {
		select {
		case m := <-gotCh:
			if seen[m.LogIndex] {
				t.Fatalf("duplicate index %d", m.LogIndex)
			}
			seen[m.LogIndex] = true
		case <-time.After(3 * time.Second):
			t.Fatalf("timeout after %d messages", i)
		}
	}
	if len(seen) != workers*each {
		t.Fatalf("received %d messages", len(seen))
	}
}

func TestTCPTransportClosed(t *testing.T) {
	tr, err := NewTCPTransport(1, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tr.Send(Message{Type: MsgAppend, To: 2}); !errors.Is(err, ErrTransportClosed) {
		t.Fatalf("Send after Close = %v, want ErrTransportClosed", err)
	}
}
