package db

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/quorumdb/quorumdb/pkg/btree"
)

var (
	ErrDatabaseClosed = errors.New("database is closed")
	ErrCASMismatch    = errors.New("compare-and-set precondition failed")
)

// DB wraps the Copy-on-Write B+Tree storage engine with thread-safe operations,
// atomic compare-and-set, batch mutations, and snapshot/restore support.
type DB struct {
	mu       sync.RWMutex
	tree     *btree.BTree
	path     string
	isClosed bool
}

// Open opens or initializes a QuorumDB storage file at path.
func Open(path string) (*DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	tree, err := btree.Open(path)
	if err != nil {
		return nil, err
	}
	return &DB{
		tree: tree,
		path: path,
	}, nil
}

// Close closes the database file.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}
	db.isClosed = true
	return db.tree.Close()
}

// Reload refreshes in-memory superblock metadata from disk.
func (db *DB) Reload() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}
	return db.tree.Reload()
}

// Sync flushes pending changes to stable storage.
func (db *DB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}
	return db.tree.Sync()
}

// Stats returns storage engine statistics.
func (db *DB) Stats() (btree.Stats, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.isClosed {
		return btree.Stats{}, ErrDatabaseClosed
	}
	return db.tree.Stats(), nil
}

// Get retrieves the value associated with key.
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.isClosed {
		return nil, ErrDatabaseClosed
	}
	return db.tree.Get(key)
}

// Scan returns sorted items in [start, end).
func (db *DB) Scan(start, end []byte, limit int) ([]btree.Item, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.isClosed {
		return nil, ErrDatabaseClosed
	}
	return db.tree.Scan(start, end, limit)
}

// ScanPrefix returns sorted items matching prefix.
func (db *DB) ScanPrefix(prefix []byte, limit int) ([]btree.Item, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.isClosed {
		return nil, ErrDatabaseClosed
	}
	return db.tree.ScanPrefix(prefix, limit)
}

// Put writes a key-value pair.
func (db *DB) Put(key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}
	return db.tree.Put(key, value)
}

// Delete deletes a key from the database.
func (db *DB) Delete(key []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}
	return db.tree.Delete(key)
}

// ApplyBatch atomically applies multiple Put/Delete mutations.
func (db *DB) ApplyBatch(ops []btree.BatchOp) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}
	return db.tree.ApplyBatch(ops)
}

// CompareAndSet atomically updates key to newValue if the current value matches
// expected (or if expectAbsent is true and key does not exist).
func (db *DB) CompareAndSet(key, expected, newValue []byte, expectAbsent bool) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}

	cur, err := db.tree.Get(key)
	if expectAbsent {
		if err == nil {
			return ErrCASMismatch
		}
		if !errors.Is(err, btree.ErrKeyNotFound) {
			return err
		}
		return db.tree.Put(key, newValue)
	}

	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return ErrCASMismatch
		}
		return err
	}
	if !bytes.Equal(cur, expected) {
		return ErrCASMismatch
	}
	return db.tree.Put(key, newValue)
}

// SnapshotTo streams a consistent, durable snapshot of the database file to w.
func (db *DB) SnapshotTo(w io.Writer) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}
	if err := db.tree.Sync(); err != nil {
		return err
	}

	f, err := os.Open(db.path)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()

	_, err = io.Copy(w, f)
	return err
}

// RestoreFrom atomically replaces the database file with the snapshot stream from r.
func (db *DB) RestoreFrom(r io.Reader) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.isClosed {
		return ErrDatabaseClosed
	}

	if err := db.tree.Close(); err != nil {
		return err
	}

	dir := filepath.Dir(db.path)
	tmpPath := filepath.Join(dir, fmt.Sprintf(".%s.restore.tmp", filepath.Base(db.path)))
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o666)
	if err != nil {
		return err
	}

	cleanup := func(cause error) error {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return cause
	}

	if _, err := io.Copy(tmpFile, r); err != nil {
		return cleanup(err)
	}
	if err := tmpFile.Sync(); err != nil {
		return cleanup(err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	if err := os.Rename(tmpPath, db.path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	tree, err := btree.Open(db.path)
	if err != nil {
		return err
	}
	db.tree = tree
	return nil
}
