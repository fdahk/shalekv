package lsm

import (
	"errors"
	"testing"
	"time"
)

func TestTTLAndExpire(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	if _, has, err := db.TTL([]byte("missing")); !errors.Is(err, ErrNotFound) || has {
		t.Fatalf("TTL(missing) = has %v, err %v", has, err)
	}

	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if ttl, has, err := db.TTL([]byte("k")); err != nil || has || ttl != 0 {
		t.Fatalf("TTL(no expiry) = %v, %v, %v", ttl, has, err)
	}

	ok, err := db.Expire([]byte("k"), time.Hour)
	if err != nil || !ok {
		t.Fatalf("Expire(existing) = %v, %v", ok, err)
	}
	ttl, has, err := db.TTL([]byte("k"))
	if err != nil || !has || ttl <= 0 || ttl > time.Hour {
		t.Fatalf("TTL(after expire) = %v, %v, %v", ttl, has, err)
	}
	if v, err := db.Get([]byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("Get after Expire = %q, %v", v, err)
	}

	if ok, err := db.Expire([]byte("missing"), time.Hour); err != nil || ok {
		t.Fatalf("Expire(missing) = %v, %v", ok, err)
	}

	ok, err = db.Expire([]byte("k"), 0)
	if err != nil || !ok {
		t.Fatalf("Expire(0) = %v, %v", ok, err)
	}
	if _, err := db.Get([]byte("k")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after Expire(0) = %v, want ErrNotFound", err)
	}
}

func TestTTLExpiryAndPersistence(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)

	if err := db.PutWithTTL([]byte("persisted"), []byte("v"), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	ttl, has, err := db.TTL([]byte("persisted"))
	if err != nil || !has || ttl <= 0 || ttl > time.Hour {
		t.Fatalf("TTL before reopen = %v, %v, %v", ttl, has, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = mustOpen(t, opts)
	defer db.Close()
	ttl, has, err = db.TTL([]byte("persisted"))
	if err != nil || !has || ttl <= 0 || ttl > time.Hour {
		t.Fatalf("TTL after reopen = %v, %v, %v", ttl, has, err)
	}

	if err := db.PutWithTTL([]byte("short"), []byte("v"), 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, _, err := db.TTL([]byte("short")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("TTL(expired) = %v, want ErrNotFound", err)
	}
}
