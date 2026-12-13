package main

import (
	"reflect"
	"testing"
)

func TestParseRaftPeersSingle(t *testing.T) {
	peers, ids, err := parseRaftPeers("", 1, "127.0.0.1:7001")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids, []uint64{1}) || peers[1] != "127.0.0.1:7001" {
		t.Fatalf("peers=%v ids=%v", peers, ids)
	}
}

func TestParseRaftPeersSpec(t *testing.T) {
	peers, ids, err := parseRaftPeers("2=127.0.0.1:7002,1=127.0.0.1:7001", 1, "")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids, []uint64{1, 2}) {
		t.Fatalf("ids = %v", ids)
	}
	if peers[1] != "127.0.0.1:7001" || peers[2] != "127.0.0.1:7002" {
		t.Fatalf("peers = %v", peers)
	}
}

func TestParseRaftPeersAddsSelf(t *testing.T) {
	peers, ids, err := parseRaftPeers("2=127.0.0.1:7002", 1, "127.0.0.1:7001")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids, []uint64{1, 2}) || peers[1] != "127.0.0.1:7001" {
		t.Fatalf("peers=%v ids=%v", peers, ids)
	}
}

func TestParseRaftPeersErrors(t *testing.T) {
	cases := []string{
		"1",
		"0=127.0.0.1:7001",
		"1=",
		"1=127.0.0.1:7001,1=127.0.0.1:7002",
	}
	for _, spec := range cases {
		if _, _, err := parseRaftPeers(spec, 1, "127.0.0.1:7001"); err == nil {
			t.Fatalf("spec %q accepted", spec)
		}
	}
	if _, _, err := parseRaftPeers("2=127.0.0.1:7002", 1, ""); err == nil {
		t.Fatal("missing self without listen accepted")
	}
}
