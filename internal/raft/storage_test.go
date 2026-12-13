package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func testEntries(from, to uint64, term uint64) []LogEntry {
	out := make([]LogEntry, 0, to-from+1)
	for i := from; i <= to; i++ {
		out = append(out, LogEntry{Index: i, Term: term, Type: EntryNormal, Data: []byte("x")})
	}
	return out
}

func openTestStorage(t *testing.T, dir string) *DiskStorage {
	t.Helper()
	s, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	return s
}

func TestStorageAppendReadRestart(t *testing.T) {
	dir := t.TempDir()
	s := openTestStorage(t, dir)
	if err := s.Append(testEntries(1, 3, 1)); err != nil {
		t.Fatal(err)
	}
	if first, _ := s.FirstIndex(); first != 1 {
		t.Fatalf("FirstIndex = %d", first)
	}
	if last, _ := s.LastIndex(); last != 3 {
		t.Fatalf("LastIndex = %d", last)
	}
	if term, err := s.Term(2); err != nil || term != 1 {
		t.Fatalf("Term(2) = %d, %v", term, err)
	}
	if term, err := s.Term(0); err != nil || term != 0 {
		t.Fatalf("Term(0) = %d, %v", term, err)
	}
	if _, err := s.Term(4); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Term(4) = %v, want ErrUnavailable", err)
	}
	got, err := s.Entries(1, 3)
	if err != nil || len(got) != 2 || got[0].Index != 1 || got[1].Index != 2 {
		t.Fatalf("Entries(1,3) = %+v, %v", got, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openTestStorage(t, dir)
	defer s.Close()
	if last, _ := s.LastIndex(); last != 3 {
		t.Fatalf("LastIndex after restart = %d", last)
	}
	if term, err := s.Term(3); err != nil || term != 1 {
		t.Fatalf("Term(3) after restart = %d, %v", term, err)
	}
}

func TestStorageTruncateAndConflict(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	defer s.Close()

	if err := s.Append(testEntries(1, 5, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Truncate(3); err != nil {
		t.Fatal(err)
	}
	if last, _ := s.LastIndex(); last != 2 {
		t.Fatalf("LastIndex after Truncate(3) = %d", last)
	}
	if err := s.Append([]LogEntry{
		{Index: 3, Term: 9, Type: EntryNormal},
		{Index: 4, Term: 9, Type: EntryNormal},
	}); err != nil {
		t.Fatal(err)
	}
	if term, err := s.Term(3); err != nil || term != 9 {
		t.Fatalf("Term(3) = %d, %v", term, err)
	}

	// 冲突追加：从 index 2 开始覆盖旧后缀。
	if err := s.Append([]LogEntry{{Index: 2, Term: 7, Type: EntryNormal}}); err != nil {
		t.Fatal(err)
	}
	if last, _ := s.LastIndex(); last != 2 {
		t.Fatalf("LastIndex after conflict append = %d", last)
	}
	if term, err := s.Term(2); err != nil || term != 7 {
		t.Fatalf("Term(2) after conflict = %d, %v", term, err)
	}
}

func TestStorageHardState(t *testing.T) {
	dir := t.TempDir()
	s := openTestStorage(t, dir)
	hs, err := s.LoadHardState()
	if err != nil || hs != (HardState{}) {
		t.Fatalf("initial HardState = %+v, %v", hs, err)
	}
	want := HardState{Term: 5, VotedFor: 2, Commit: 3}
	if err := s.SaveHardState(want); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s = openTestStorage(t, dir)
	defer s.Close()
	got, err := s.LoadHardState()
	if err != nil || got != want {
		t.Fatalf("HardState after restart = %+v, %v", got, err)
	}
}

func TestStorageTornTail(t *testing.T) {
	dir := t.TempDir()
	s := openTestStorage(t, dir)
	if err := s.Append(testEntries(1, 2, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// 在文件末尾追加一条“头完整、payload 不完整”的记录。
	f, err := os.OpenFile(filepath.Join(dir, "raft.log"), os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], 100)
	binary.BigEndian.PutUint32(hdr[4:8], 12345)
	if _, err := f.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("short")); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	s = openTestStorage(t, dir)
	defer s.Close()
	if last, _ := s.LastIndex(); last != 2 {
		t.Fatalf("LastIndex after torn tail = %d", last)
	}
	if err := s.Append([]LogEntry{{Index: 3, Term: 2, Type: EntryNormal}}); err != nil {
		t.Fatalf("append after torn tail: %v", err)
	}
}

func TestStorageCorruptMiddle(t *testing.T) {
	dir := t.TempDir()
	s := openTestStorage(t, dir)
	if err := s.Append(testEntries(1, 3, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(dir, "raft.log")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// 第一条记录：8B header + payload；翻 payload 第一个字节，CRC 必然不匹配。
	if len(raw) < 10 {
		t.Fatalf("log too short: %d", len(raw))
	}
	raw[8] ^= 0xff
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := OpenStorage(dir); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("OpenStorage corrupt middle = %v, want ErrCorruptLog", err)
	}
}

func TestStorageRejectInvalidAppend(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	defer s.Close()

	if err := s.Append([]LogEntry{{Index: 0, Term: 1}}); err == nil {
		t.Fatal("index 0 accepted")
	}
	if err := s.Append([]LogEntry{{Index: 2, Term: 1}}); err == nil {
		t.Fatal("non-1 first index accepted on empty log")
	}
	if err := s.Append(testEntries(1, 2, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Append([]LogEntry{{Index: 4, Term: 2}}); err == nil {
		t.Fatal("gap append accepted")
	}
}

func TestStorageSnapshotCompactRestart(t *testing.T) {
	dir := t.TempDir()
	s := openTestStorage(t, dir)
	if err := s.Append(testEntries(1, 5, 1)); err != nil {
		t.Fatal(err)
	}
	snap := Snapshot{Index: 3, Term: 2, Data: []byte{1, 2, 3, 4}}
	if err := s.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if first, _ := s.FirstIndex(); first != 4 {
		t.Fatalf("FirstIndex = %d, want 4", first)
	}
	if last, _ := s.LastIndex(); last != 5 {
		t.Fatalf("LastIndex = %d, want 5", last)
	}
	if term, err := s.Term(3); err != nil || term != 2 {
		t.Fatalf("Term(3) = %d, %v", term, err)
	}
	if _, err := s.Term(2); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Term(2) = %v, want ErrCompacted", err)
	}
	if _, err := s.Entries(3, 6); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Entries(3,6) = %v, want ErrCompacted", err)
	}
	got, err := s.Entries(4, 6)
	if err != nil || len(got) != 2 || got[0].Index != 4 || got[1].Index != 5 {
		t.Fatalf("Entries(4,6) = %+v, %v", got, err)
	}
	if err := s.Append([]LogEntry{{Index: 6, Term: 3, Type: EntryNormal}}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s = openTestStorage(t, dir)
	defer s.Close()
	gotSnap, err := s.LoadSnapshot()
	if err != nil || gotSnap.Index != 3 || gotSnap.Term != 2 || !bytes.Equal(gotSnap.Data, snap.Data) {
		t.Fatalf("LoadSnapshot = %+v, %v", gotSnap, err)
	}
	if last, _ := s.LastIndex(); last != 6 {
		t.Fatalf("LastIndex after restart = %d, want 6", last)
	}
	if term, err := s.Term(4); err != nil || term != 1 {
		t.Fatalf("Term(4) = %d, %v", term, err)
	}
}

func TestStorageSnapshotTruncateSuffix(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	defer s.Close()
	if err := s.Append(testEntries(1, 5, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshot(Snapshot{Index: 2, Term: 1, Data: []byte("s")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Truncate(3); err != nil {
		t.Fatal(err)
	}
	if last, _ := s.LastIndex(); last != 2 {
		t.Fatalf("LastIndex after Truncate(3) = %d, want 2", last)
	}
	if err := s.Append([]LogEntry{{Index: 3, Term: 9, Type: EntryNormal}}); err != nil {
		t.Fatal(err)
	}
	if term, err := s.Term(3); err != nil || term != 9 {
		t.Fatalf("Term(3) = %d, %v", term, err)
	}
}

func TestStorageSnapshotCorrupt(t *testing.T) {
	dir := t.TempDir()
	s := openTestStorage(t, dir)
	if err := s.SaveSnapshot(Snapshot{Index: 1, Term: 1, Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	path := filepath.Join(dir, "raft.snapshot")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[0] ^= 0xff
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStorage(dir); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("OpenStorage corrupt snapshot = %v, want ErrCorruptLog", err)
	}
}

func TestStorageConfigRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s := openTestStorage(t, dir)
	got, err := s.LoadConfig()
	if err != nil || len(got) != 0 {
		t.Fatalf("initial config = %v, %v", got, err)
	}
	want := []uint64{1, 2, 3}
	if err := s.SaveConfig(want); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s = openTestStorage(t, dir)
	defer s.Close()
	got, err = s.LoadConfig()
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("config after restart = %v, %v, want %v", got, err, want)
	}
}
