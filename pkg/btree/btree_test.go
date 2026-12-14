package btree

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func openTestTree(t *testing.T) (*BTree, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	tree, err := Open(path)
	if err != nil {
		t.Fatalf("Open(%q): %v", path, err)
	}
	t.Cleanup(func() {
		_ = tree.Close()
	})
	return tree, path
}

func TestBasicCRUDAndValidation(t *testing.T) {
	tree, _ := openTestTree(t)

	if err := tree.Put(nil, []byte("v")); !errors.Is(err, ErrKeyEmpty) {
		t.Fatalf("expected ErrKeyEmpty, got %v", err)
	}
	if err := tree.Put(make([]byte, MaxKeySize+1), []byte("v")); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("expected ErrKeyTooLarge, got %v", err)
	}
	if err := tree.Put([]byte("k"), make([]byte, MaxValueSize+1)); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("expected ErrValueTooLarge, got %v", err)
	}
	if _, err := tree.Get([]byte("missing")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
	if err := tree.Delete([]byte("missing")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound on delete, got %v", err)
	}

	if err := tree.Put([]byte("alpha"), []byte("one")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := tree.Get([]byte("alpha"))
	if err != nil || string(got) != "one" {
		t.Fatalf("Get: got %q, err=%v", got, err)
	}

	// Update existing key
	if err := tree.Put([]byte("alpha"), []byte("two")); err != nil {
		t.Fatalf("Put update: %v", err)
	}
	got, err = tree.Get([]byte("alpha"))
	if err != nil || string(got) != "two" {
		t.Fatalf("Get after update: got %q, err=%v", got, err)
	}

	if st := tree.Stats(); st.ItemCount != 1 {
		t.Fatalf("expected ItemCount=1, got %d", st.ItemCount)
	}

	if err := tree.Delete([]byte("alpha")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := tree.Get([]byte("alpha")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound after delete, got %v", err)
	}
	if st := tree.Stats(); st.ItemCount != 0 {
		t.Fatalf("expected ItemCount=0, got %d", st.ItemCount)
	}
}

func TestMultiLevelSplitsDeletesAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scale.db")
	tree, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const total = 2500
	rng := rand.New(rand.NewSource(42))
	perm := rng.Perm(total)
	expected := make(map[string]string, total)

	// Insert in random order to exercise splits across multiple tree levels.
	for _, i := range perm {
		k := fmt.Sprintf("key-%05d", i)
		v := fmt.Sprintf("val-%05d-payload", i)
		if err := tree.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
		expected[k] = v
	}

	if st := tree.Stats(); st.ItemCount != total {
		t.Fatalf("expected ItemCount=%d, got %d", total, st.ItemCount)
	}

	// Update 500 keys with larger values.
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("key-%05d", i*3%total)
		v := fmt.Sprintf("updated-%05d-%s", i, bytes.Repeat([]byte("x"), 64))
		if err := tree.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("Put update(%s): %v", k, err)
		}
		expected[k] = v
	}

	// Delete 1500 keys to trigger borrowing, merging, and page reclamation.
	delOrder := rng.Perm(total)[:1500]
	for _, i := range delOrder {
		k := fmt.Sprintf("key-%05d", i)
		if err := tree.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete(%s): %v", k, err)
		}
		delete(expected, k)
	}

	if st := tree.Stats(); st.ItemCount != uint64(len(expected)) {
		t.Fatalf("ItemCount mismatch: got %d, want %d", st.ItemCount, len(expected))
	}

	// Close and reopen from disk to verify persistence and superblock recovery.
	if err := tree.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	tree2, err := Open(path)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = tree2.Close() }()

	if st := tree2.Stats(); st.ItemCount != uint64(len(expected)) {
		t.Fatalf("after reopen ItemCount=%d, want %d", st.ItemCount, len(expected))
	}

	for k, want := range expected {
		got, err := tree2.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s) after reopen: %v", k, err)
		}
		if string(got) != want {
			t.Fatalf("Get(%s): got %q, want %q", k, got, want)
		}
	}

	for _, i := range delOrder {
		k := fmt.Sprintf("key-%05d", i)
		if _, err := tree2.Get([]byte(k)); !errors.Is(err, ErrKeyNotFound) {
			t.Fatalf("deleted key %s still present (err=%v)", k, err)
		}
	}
}

func TestMaxSizeItemUpdatesAndSplits(t *testing.T) {
	tree, _ := openTestTree(t)

	// Insert small values, then grow middle item to MaxValueSize to force split.
	for i := 0; i < 40; i++ {
		k := fmt.Sprintf("item-%03d", i)
		if err := tree.Put([]byte(k), []byte("small")); err != nil {
			t.Fatalf("Put small %s: %v", k, err)
		}
	}

	bigVal := bytes.Repeat([]byte("Z"), MaxValueSize)
	for i := 0; i < 40; i++ {
		k := fmt.Sprintf("item-%03d", i)
		if err := tree.Put([]byte(k), bigVal); err != nil {
			t.Fatalf("Put max value %s: %v", k, err)
		}
	}

	for i := 0; i < 40; i++ {
		k := fmt.Sprintf("item-%03d", i)
		got, err := tree.Get([]byte(k))
		if err != nil || !bytes.Equal(got, bigVal) {
			t.Fatalf("Get(%s) failed: err=%v len=%d", k, err, len(got))
		}
	}
}

func TestScanAndBatch(t *testing.T) {
	tree, _ := openTestTree(t)

	ops := []BatchOp{
		{Key: []byte("user:003"), Value: []byte("carol")},
		{Key: []byte("user:001"), Value: []byte("alice")},
		{Key: []byte("user:002"), Value: []byte("bob")},
		{Key: []byte("cfg:timeout"), Value: []byte("3s")},
		{Key: []byte("user:999"), Value: []byte("temp")},
		{Delete: true, Key: []byte("user:999")},
		{Delete: true, Key: []byte("nonexistent")},
	}
	if err := tree.ApplyBatch(ops); err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}

	items, err := tree.ScanPrefix([]byte("user:"), 10)
	if err != nil {
		t.Fatalf("ScanPrefix: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("expected 3 user items, got %d", len(items))
	}
	wantKeys := []string{"user:001", "user:002", "user:003"}
	for i, wk := range wantKeys {
		if string(items[i].Key) != wk {
			t.Fatalf("scan[%d].Key = %q, want %q", i, items[i].Key, wk)
		}
	}

	limited, err := tree.Scan([]byte("user:001"), []byte("user:003"), 1)
	if err != nil {
		t.Fatalf("Scan with limit: %v", err)
	}
	if len(limited) != 1 || string(limited[0].Key) != "user:001" {
		t.Fatalf("unexpected limited scan result: %+v", limited)
	}
}

func TestDualSuperblockCrashFallbackAndCRC(t *testing.T) {
	path := filepath.Join(t.TempDir(), "crash.db")
	tree, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := tree.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Put k1: %v", err)
	}
	if err := tree.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Put k2: %v", err)
	}

	gen := tree.Stats().Generation
	_ = tree.Close()

	// Corrupt the newest superblock slot (generation % 2) to simulate a torn write during commit.
	f, err := os.OpenFile(path, os.O_RDWR, 0o666)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	newestSlot := int64(gen%2) * PageSize
	if _, err := f.WriteAt([]byte("CORRUPTED_TORN_SUPERBLOCK"), newestSlot); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	_ = f.Close()

	recovered, err := Open(path)
	if err != nil {
		t.Fatalf("Open after torn newest superblock: %v", err)
	}
	defer func() { _ = recovered.Close() }()

	if recovered.Stats().Generation != gen-1 {
		t.Fatalf("expected fallback to generation %d, got %d", gen-1, recovered.Stats().Generation)
	}
	if v, err := recovered.Get([]byte("k1")); err != nil || string(v) != "v1" {
		t.Fatalf("expected k1=v1 from previous generation, got %q, err=%v", v, err)
	}
}

func BenchmarkBTreePut(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.db")
	tree, err := Open(path)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = tree.Close() }()

	val := []byte("benchmark-value-payload")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := []byte(fmt.Sprintf("k-%08d", i))
		if err := tree.Put(k, val); err != nil {
			b.Fatalf("Put: %v", err)
		}
	}
}

func BenchmarkBTreeGet(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench_get.db")
	tree, err := Open(path)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = tree.Close() }()

	const n = 500
	val := []byte("benchmark-value-payload")
	for i := 0; i < n; i++ {
		if err := tree.Put([]byte(fmt.Sprintf("k-%08d", i)), val); err != nil {
			b.Fatalf("Put: %v", err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := []byte(fmt.Sprintf("k-%08d", i%n))
		if _, err := tree.Get(k); err != nil {
			b.Fatalf("Get: %v", err)
		}
	}
}
