package db

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/quorumdb/quorumdb/pkg/btree"
)

func TestCompareAndSetAndSnapshotRestore(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "src.db")
	dstPath := filepath.Join(dir, "dst.db")

	src, err := Open(srcPath)
	if err != nil {
		t.Fatalf("Open src: %v", err)
	}
	defer func() { _ = src.Close() }()

	// Expect absent succeeds only when key does not exist.
	if err := src.CompareAndSet([]byte("lock"), nil, []byte("owner1"), true); err != nil {
		t.Fatalf("CAS expect_absent: %v", err)
	}
	if err := src.CompareAndSet([]byte("lock"), nil, []byte("owner2"), true); !errors.Is(err, ErrCASMismatch) {
		t.Fatalf("expected ErrCASMismatch on duplicate absent CAS, got %v", err)
	}
	if err := src.CompareAndSet([]byte("lock"), []byte("wrong"), []byte("owner2"), false); !errors.Is(err, ErrCASMismatch) {
		t.Fatalf("expected ErrCASMismatch on wrong expected value, got %v", err)
	}
	if err := src.CompareAndSet([]byte("lock"), []byte("owner1"), []byte("owner2"), false); err != nil {
		t.Fatalf("CAS update: %v", err)
	}

	for i := 0; i < 50; i++ {
		if err := src.Put([]byte(fmt.Sprintf("k-%02d", i)), []byte(fmt.Sprintf("v-%02d", i))); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}

	var snap bytes.Buffer
	if err := src.SnapshotTo(&snap); err != nil {
		t.Fatalf("SnapshotTo: %v", err)
	}

	dst, err := Open(dstPath)
	if err != nil {
		t.Fatalf("Open dst: %v", err)
	}
	defer func() { _ = dst.Close() }()

	if err := dst.RestoreFrom(&snap); err != nil {
		t.Fatalf("RestoreFrom: %v", err)
	}

	gotLock, err := dst.Get([]byte("lock"))
	if err != nil || string(gotLock) != "owner2" {
		t.Fatalf("restored lock = %q, err=%v", gotLock, err)
	}
	for i := 0; i < 50; i++ {
		got, err := dst.Get([]byte(fmt.Sprintf("k-%02d", i)))
		if err != nil || string(got) != fmt.Sprintf("v-%02d", i) {
			t.Fatalf("restored k-%02d = %q, err=%v", i, got, err)
		}
	}
}

func TestConcurrentAccess(t *testing.T) {
	database, err := Open(filepath.Join(t.TempDir(), "concurrent.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	for i := 0; i < 50; i++ {
		if err := database.Put([]byte(fmt.Sprintf("seed-%02d", i)), []byte("init")); err != nil {
			t.Fatalf("seed Put: %v", err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)

	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				k := []byte(fmt.Sprintf("w-%d-%d", id, i))
				v := []byte(fmt.Sprintf("val-%d-%d", id, i))
				if err := database.Put(k, v); err != nil {
					errCh <- err
					return
				}
				got, err := database.Get(k)
				if err != nil || !bytes.Equal(got, v) {
					errCh <- fmt.Errorf("readback mismatch: %v", err)
					return
				}
			}
		}(g)
	}

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				k := []byte(fmt.Sprintf("seed-%02d", i%50))
				if _, err := database.Get(k); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
					errCh <- err
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent error: %v", err)
	}
}
