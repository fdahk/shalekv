package lsm

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDeleteIfExists(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	ok, err := db.DeleteIfExists([]byte("k"))
	if err != nil || !ok {
		t.Fatalf("DeleteIfExists(existing) = %v, %v", ok, err)
	}
	if _, err := db.Get([]byte("k")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after delete = %v, want ErrNotFound", err)
	}
	ok, err = db.DeleteIfExists([]byte("k"))
	if err != nil || ok {
		t.Fatalf("DeleteIfExists(missing) = %v, %v", ok, err)
	}
	if _, err := db.DeleteIfExists(nil); err == nil {
		t.Fatal("expected error for empty key")
	}
}

func TestDeleteIfExistsConcurrent(t *testing.T) {
	opts := testOptions(t)
	db := mustOpen(t, opts)
	defer db.Close()

	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	var success atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := db.DeleteIfExists([]byte("k"))
			if err != nil {
				t.Errorf("DeleteIfExists: %v", err)
				return
			}
			if ok {
				success.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := success.Load(); got != 1 {
		t.Fatalf("concurrent deletes reported %d successes, want exactly 1", got)
	}
}
