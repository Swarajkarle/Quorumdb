package btree

import (
	"bytes"
	"math"
	"sync"
)

// BatchOp represents a single Put or Delete mutation in an atomic batch.
type BatchOp struct {
	Delete bool
	Key    []byte
	Value  []byte
}

// Stats captures runtime and storage statistics for the B+Tree.
type Stats struct {
	ItemCount     uint64 `json:"item_count"`
	Generation    uint64 `json:"generation"`
	RootPageID    PageID `json:"root_page_id"`
	NextPageID    PageID `json:"next_page_id"`
	FreePageCount int    `json:"free_page_count"`
	PageSize      int    `json:"page_size"`
}

// BTree is a thread-safe, crash-safe Copy-on-Write B+Tree backed by 4KB pages.
type BTree struct {
	mu      sync.RWMutex
	storage *Storage
}

// Open opens or creates a B+Tree database file at storagePath.
func Open(storagePath string) (*BTree, error) {
	s, err := OpenStorage(storagePath)
	if err != nil {
		return nil, err
	}
	return &BTree{storage: s}, nil
}

// Reload refreshes in-memory superblock metadata from disk.
func (t *BTree) Reload() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.storage.ReloadHeader()
}

// Close closes the B+Tree storage file.
func (t *BTree) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.storage.Close()
}

// Sync flushes the underlying storage file to disk.
func (t *BTree) Sync() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.storage.Sync()
}

// Stats returns current tree and storage metrics.
func (t *BTree) Stats() Stats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return Stats{
		ItemCount:     t.storage.ItemCount(),
		Generation:    t.storage.Generation(),
		RootPageID:    t.storage.RootPageID(),
		NextPageID:    t.storage.NextPageID(),
		FreePageCount: t.storage.FreePageCount(),
		PageSize:      PageSize,
	}
}

// Get retrieves the value for key, or ErrKeyNotFound if absent.
func (t *BTree) Get(key []byte) ([]byte, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	root, err := t.storage.GetNode(t.storage.RootPageID())
	if err != nil {
		return nil, err
	}
	return t.search(root, key)
}

func (t *BTree) search(node *Node, key []byte) ([]byte, error) {
	for node.pageType == InternalPage {
		idx := node.FindChildIndex(key)
		child, err := t.storage.GetNode(node.children[idx])
		if err != nil {
			return nil, err
		}
		node = child
	}

	pos, found := node.FindKey(key)
	if !found {
		return nil, ErrKeyNotFound
	}
	valCopy := make([]byte, len(node.items[pos].Value))
	copy(valCopy, node.items[pos].Value)
	return valCopy, nil
}

// Scan returns sorted items in [start, end). If start is nil, starts from the minimum key.
// If end is nil, scans to the maximum key. If limit > 0, returns at most limit items.
func (t *BTree) Scan(start, end []byte, limit int) ([]Item, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	root, err := t.storage.GetNode(t.storage.RootPageID())
	if err != nil {
		return nil, err
	}

	var out []Item
	if err := t.scanNode(root, start, end, limit, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ScanPrefix returns sorted items whose keys begin with prefix.
func (t *BTree) ScanPrefix(prefix []byte, limit int) ([]Item, error) {
	var end []byte
	if len(prefix) > 0 {
		end = prefixUpperBound(prefix)
	}
	return t.Scan(prefix, end, limit)
}

func prefixUpperBound(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xFF {
			bound := make([]byte, i+1)
			copy(bound, prefix[:i+1])
			bound[i]++
			return bound
		}
	}
	return nil
}

func (t *BTree) scanNode(node *Node, start, end []byte, limit int, out *[]Item) error {
	if limit > 0 && len(*out) >= limit {
		return nil
	}

	if node.pageType == LeafPage {
		i := 0
		if len(start) > 0 {
			i, _ = node.FindKey(start)
		}
		for ; i < len(node.items); i++ {
			it := node.items[i]
			if len(end) > 0 && bytes.Compare(it.Key, end) >= 0 {
				return nil
			}
			k := make([]byte, len(it.Key))
			copy(k, it.Key)
			v := make([]byte, len(it.Value))
			copy(v, it.Value)
			*out = append(*out, Item{Key: k, Value: v})
			if limit > 0 && len(*out) >= limit {
				return nil
			}
		}
		return nil
	}

	startChild := 0
	if len(start) > 0 {
		startChild = node.FindChildIndex(start)
	}
	for c := startChild; c < len(node.children); c++ {
		if c > 0 && len(end) > 0 && bytes.Compare(node.keys[c-1], end) >= 0 {
			break
		}
		child, err := t.storage.GetNode(node.children[c])
		if err != nil {
			return err
		}
		if err := t.scanNode(child, start, end, limit, out); err != nil {
			return err
		}
		if limit > 0 && len(*out) >= limit {
			break
		}
	}
	return nil
}

// Put inserts or updates a key-value pair atomically.
func (t *BTree) Put(key, value []byte) error {
	if err := validateKey(key); err != nil {
		return err
	}
	if len(value) > MaxValueSize {
		return ErrValueTooLarge
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.storage.BeginTx(); err != nil {
		return err
	}
	if err := t.putInTx(key, value); err != nil {
		t.storage.AbortTx()
		return err
	}
	return t.storage.CommitTx()
}

// Delete removes key from the B+Tree, returning ErrKeyNotFound if absent.
func (t *BTree) Delete(key []byte) error {
	if err := validateKey(key); err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.storage.BeginTx(); err != nil {
		return err
	}
	if err := t.deleteInTx(key); err != nil {
		t.storage.AbortTx()
		return err
	}
	return t.storage.CommitTx()
}

// ApplyBatch executes a slice of Put and Delete operations inside a single atomic transaction.
// Deleting a missing key in a batch is treated as a no-op so batches are idempotent.
func (t *BTree) ApplyBatch(ops []BatchOp) error {
	for _, op := range ops {
		if err := validateKey(op.Key); err != nil {
			return err
		}
		if !op.Delete && len(op.Value) > MaxValueSize {
			return ErrValueTooLarge
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.storage.BeginTx(); err != nil {
		return err
	}
	for _, op := range ops {
		if op.Delete {
			err := t.deleteInTx(op.Key)
			if err != nil && err != ErrKeyNotFound {
				t.storage.AbortTx()
				return err
			}
		} else {
			if err := t.putInTx(op.Key, op.Value); err != nil {
				t.storage.AbortTx()
				return err
			}
		}
	}
	return t.storage.CommitTx()
}

func validateKey(key []byte) error {
	if len(key) == 0 {
		return ErrKeyEmpty
	}
	if len(key) > MaxKeySize {
		return ErrKeyTooLarge
	}
	return nil
}

func (t *BTree) putInTx(key, value []byte) error {
	rootID := t.storage.RootPageID()
	root, err := t.storage.GetNode(rootID)
	if err != nil {
		return err
	}

	newRoot, sepKey, rightChild, inserted, err := t.insert(root, key, value)
	if err != nil {
		return err
	}

	if rightChild != nil {
		topRoot, err := t.storage.AllocateInternal()
		if err != nil {
			return err
		}
		topRoot.keys = [][]byte{sepKey}
		topRoot.children = []PageID{newRoot.id, rightChild.id}
		t.storage.SetRootPageID(topRoot.id)
	} else if newRoot.id != rootID {
		t.storage.SetRootPageID(newRoot.id)
	}

	if inserted {
		t.storage.AdjustItemCount(1)
	}
	return nil
}

func (t *BTree) insert(node *Node, key, value []byte) (*Node, []byte, *Node, bool, error) {
	if node.pageType == LeafPage {
		clone, err := t.storage.CloneForWrite(node)
		if err != nil {
			return nil, nil, nil, false, err
		}

		pos, found := clone.FindKey(key)
		kCopy := make([]byte, len(key))
		copy(kCopy, key)
		vCopy := make([]byte, len(value))
		copy(vCopy, value)

		inserted := false
		if found {
			clone.items[pos].Value = vCopy
		} else {
			clone.items = append(clone.items, Item{})
			copy(clone.items[pos+1:], clone.items[pos:])
			clone.items[pos] = Item{Key: kCopy, Value: vCopy}
			inserted = true
		}

		if clone.SerializedSize() <= PageSize {
			return clone, nil, nil, inserted, nil
		}

		right, sepKey, err := t.splitLeaf(clone)
		if err != nil {
			return nil, nil, nil, false, err
		}
		return clone, sepKey, right, inserted, nil
	}

	// Internal node
	childIdx := node.FindChildIndex(key)
	child, err := t.storage.GetNode(node.children[childIdx])
	if err != nil {
		return nil, nil, nil, false, err
	}

	newChild, childSep, rightChild, inserted, err := t.insert(child, key, value)
	if err != nil {
		return nil, nil, nil, false, err
	}

	clone, err := t.storage.CloneForWrite(node)
	if err != nil {
		return nil, nil, nil, false, err
	}
	clone.children[childIdx] = newChild.id

	if rightChild == nil {
		return clone, nil, nil, inserted, nil
	}

	// Insert promoted separator key and right child pointer.
	clone.keys = append(clone.keys, nil)
	copy(clone.keys[childIdx+1:], clone.keys[childIdx:])
	clone.keys[childIdx] = childSep

	clone.children = append(clone.children, InvalidPageID)
	copy(clone.children[childIdx+2:], clone.children[childIdx+1:])
	clone.children[childIdx+1] = rightChild.id

	if clone.SerializedSize() <= PageSize {
		return clone, nil, nil, inserted, nil
	}

	rightInternal, promotedKey, err := t.splitInternal(clone)
	if err != nil {
		return nil, nil, nil, false, err
	}
	return clone, promotedKey, rightInternal, inserted, nil
}

func (t *BTree) splitLeaf(left *Node) (*Node, []byte, error) {
	n := len(left.items)
	totalPayload := left.PayloadBytes()
	maxPayload := PageSize - NodeHeaderSize

	// Choose split index i in [1, n-1] that keeps both halves <= maxPayload
	// and minimizes size imbalance.
	bestIdx := -1
	bestDiff := math.MaxInt
	leftBytes := 0
	for i := 0; i < n-1; i++ {
		leftBytes += leafItemSize(len(left.items[i].Key), len(left.items[i].Value))
		rightBytes := totalPayload - leftBytes
		if leftBytes <= maxPayload && rightBytes <= maxPayload {
			diff := leftBytes - rightBytes
			if diff < 0 {
				diff = -diff
			}
			if diff < bestDiff {
				bestDiff = diff
				bestIdx = i + 1
			}
		}
	}
	if bestIdx < 1 {
		bestIdx = n / 2
	}

	right, err := t.storage.AllocateLeaf()
	if err != nil {
		return nil, nil, err
	}

	right.items = make([]Item, n-bestIdx)
	copy(right.items, left.items[bestIdx:])
	left.items = left.items[:bestIdx]

	sep := make([]byte, len(right.items[0].Key))
	copy(sep, right.items[0].Key)
	return right, sep, nil
}

func (t *BTree) splitInternal(left *Node) (*Node, []byte, error) {
	n := len(left.keys)
	maxPayload := PageSize - NodeHeaderSize

	// Choose split key index m in [1, n-2] (or n/2) so both sides fit in a page.
	bestMid := n / 2
	bestDiff := math.MaxInt

	// Prefix byte sizes of left.keys[i] + child[i]
	prefixBytes := make([]int, n+1)
	for i := 0; i < n; i++ {
		prefixBytes[i+1] = prefixBytes[i] + internalKeySize(len(left.keys[i]))
	}
	totalChildAndKey := prefixBytes[n] + 8

	for mid := 1; mid < n-1; mid++ {
		lBytes := prefixBytes[mid] + 8
		rBytes := totalChildAndKey - prefixBytes[mid+1]
		if lBytes <= maxPayload && rBytes <= maxPayload {
			diff := lBytes - rBytes
			if diff < 0 {
				diff = -diff
			}
			if diff < bestDiff {
				bestDiff = diff
				bestMid = mid
			}
		}
	}

	right, err := t.storage.AllocateInternal()
	if err != nil {
		return nil, nil, err
	}

	promoted := make([]byte, len(left.keys[bestMid]))
	copy(promoted, left.keys[bestMid])

	right.keys = make([][]byte, n-(bestMid+1))
	copy(right.keys, left.keys[bestMid+1:])
	right.children = make([]PageID, len(left.children)-(bestMid+1))
	copy(right.children, left.children[bestMid+1:])

	left.keys = left.keys[:bestMid]
	left.children = left.children[:bestMid+1]

	return right, promoted, nil
}

func (t *BTree) deleteInTx(key []byte) error {
	rootID := t.storage.RootPageID()
	root, err := t.storage.GetNode(rootID)
	if err != nil {
		return err
	}

	newRoot, err := t.delete(root, key)
	if err != nil {
		return err
	}

	// Collapse root if it is an internal node with a single remaining child.
	if newRoot.pageType == InternalPage && len(newRoot.keys) == 0 && len(newRoot.children) == 1 {
		promotedID := newRoot.children[0]
		t.storage.FreeNode(newRoot.id)
		t.storage.SetRootPageID(promotedID)
	} else if newRoot.id != rootID {
		t.storage.SetRootPageID(newRoot.id)
	}

	t.storage.AdjustItemCount(-1)
	return nil
}

func (t *BTree) delete(node *Node, key []byte) (*Node, error) {
	if node.pageType == LeafPage {
		pos, found := node.FindKey(key)
		if !found {
			return nil, ErrKeyNotFound
		}
		clone, err := t.storage.CloneForWrite(node)
		if err != nil {
			return nil, err
		}
		clone.items = append(clone.items[:pos], clone.items[pos+1:]...)
		return clone, nil
	}

	childIdx := node.FindChildIndex(key)
	child, err := t.storage.GetNode(node.children[childIdx])
	if err != nil {
		return nil, err
	}

	newChild, err := t.delete(child, key)
	if err != nil {
		return nil, err
	}

	clone, err := t.storage.CloneForWrite(node)
	if err != nil {
		return nil, err
	}
	clone.children[childIdx] = newChild.id

	if isUnderfull(newChild) && len(clone.children) > 1 {
		if err := t.rebalanceChild(clone, childIdx, newChild); err != nil {
			return nil, err
		}
	}

	return clone, nil
}

func isUnderfull(n *Node) bool {
	if n.pageType == LeafPage {
		return len(n.items) == 0 || n.PayloadBytes() < minFillBytes
	}
	return len(n.keys) == 0 || n.PayloadBytes() < minFillBytes
}

func (t *BTree) rebalanceChild(parent *Node, idx int, child *Node) error {
	// 1. Try borrowing from left sibling
	if idx > 0 {
		left, err := t.storage.GetNode(parent.children[idx-1])
		if err != nil {
			return err
		}
		if canBorrowFromLeft(left, child, parent.keys[idx-1]) {
			leftClone, err := t.storage.CloneForWrite(left)
			if err != nil {
				return err
			}
			parent.children[idx-1] = leftClone.id
			borrowFromLeft(parent, idx, leftClone, child)
			return nil
		}
	}

	// 2. Try borrowing from right sibling
	if idx < len(parent.children)-1 {
		right, err := t.storage.GetNode(parent.children[idx+1])
		if err != nil {
			return err
		}
		if canBorrowFromRight(child, right, parent.keys[idx]) {
			rightClone, err := t.storage.CloneForWrite(right)
			if err != nil {
				return err
			}
			parent.children[idx+1] = rightClone.id
			borrowFromRight(parent, idx, child, rightClone)
			return nil
		}
	}

	// 3. Merge with left sibling
	if idx > 0 {
		left, err := t.storage.GetNode(parent.children[idx-1])
		if err != nil {
			return err
		}
		if canMerge(left, child, parent.keys[idx-1]) {
			leftClone, err := t.storage.CloneForWrite(left)
			if err != nil {
				return err
			}
			parent.children[idx-1] = leftClone.id
			mergeNodes(parent, idx-1, leftClone, child)
			t.storage.FreeNode(child.id)
			return nil
		}
	}

	// 4. Merge with right sibling
	if idx < len(parent.children)-1 {
		right, err := t.storage.GetNode(parent.children[idx+1])
		if err != nil {
			return err
		}
		if canMerge(child, right, parent.keys[idx]) {
			rightClone, err := t.storage.CloneForWrite(right)
			if err != nil {
				return err
			}
			mergeNodes(parent, idx, child, rightClone)
			t.storage.FreeNode(rightClone.id)
			return nil
		}
	}

	return nil
}

func canBorrowFromLeft(left, right *Node, sep []byte) bool {
	if left.pageType == LeafPage {
		if len(left.items) <= 1 {
			return false
		}
		last := left.items[len(left.items)-1]
		sz := leafItemSize(len(last.Key), len(last.Value))
		return left.PayloadBytes()-sz >= minFillBytes && right.SerializedSize()+sz <= PageSize
	}
	if len(left.keys) <= 1 {
		return false
	}
	lastKey := left.keys[len(left.keys)-1]
	removeSz := internalKeySize(len(lastKey))
	addSz := internalKeySize(len(sep))
	return left.PayloadBytes()-removeSz >= minFillBytes && right.SerializedSize()+addSz <= PageSize
}

func borrowFromLeft(parent *Node, rightIdx int, left, right *Node) {
	if left.pageType == LeafPage {
		item := left.items[len(left.items)-1]
		left.items = left.items[:len(left.items)-1]

		right.items = append(right.items, Item{})
		copy(right.items[1:], right.items[:len(right.items)-1])
		right.items[0] = item

		sep := make([]byte, len(right.items[0].Key))
		copy(sep, right.items[0].Key)
		parent.keys[rightIdx-1] = sep
		return
	}

	// Internal node: pull parent.keys[rightIdx-1] down, push left's rightmost key up.
	sep := parent.keys[rightIdx-1]
	promoted := left.keys[len(left.keys)-1]
	movedChild := left.children[len(left.children)-1]

	left.keys = left.keys[:len(left.keys)-1]
	left.children = left.children[:len(left.children)-1]

	right.keys = append([][]byte{sep}, right.keys...)
	right.children = append([]PageID{movedChild}, right.children...)
	parent.keys[rightIdx-1] = promoted
}

func canBorrowFromRight(left, right *Node, sep []byte) bool {
	if right.pageType == LeafPage {
		if len(right.items) <= 1 {
			return false
		}
		first := right.items[0]
		sz := leafItemSize(len(first.Key), len(first.Value))
		return right.PayloadBytes()-sz >= minFillBytes && left.SerializedSize()+sz <= PageSize
	}
	if len(right.keys) <= 1 {
		return false
	}
	firstKey := right.keys[0]
	removeSz := internalKeySize(len(firstKey))
	addSz := internalKeySize(len(sep))
	return right.PayloadBytes()-removeSz >= minFillBytes && left.SerializedSize()+addSz <= PageSize
}

func borrowFromRight(parent *Node, leftIdx int, left, right *Node) {
	if right.pageType == LeafPage {
		item := right.items[0]
		right.items = append(right.items[:0], right.items[1:]...)
		left.items = append(left.items, item)

		sep := make([]byte, len(right.items[0].Key))
		copy(sep, right.items[0].Key)
		parent.keys[leftIdx] = sep
		return
	}

	sep := parent.keys[leftIdx]
	promoted := right.keys[0]
	movedChild := right.children[0]

	right.keys = append(right.keys[:0], right.keys[1:]...)
	right.children = append(right.children[:0], right.children[1:]...)

	left.keys = append(left.keys, sep)
	left.children = append(left.children, movedChild)
	parent.keys[leftIdx] = promoted
}

func canMerge(left, right *Node, sep []byte) bool {
	if left.pageType == LeafPage {
		return NodeHeaderSize+left.PayloadBytes()+right.PayloadBytes() <= PageSize
	}
	return NodeHeaderSize+left.PayloadBytes()+2+len(sep)+right.PayloadBytes() <= PageSize
}

func mergeNodes(parent *Node, keyIdx int, left, right *Node) {
	if left.pageType == LeafPage {
		left.items = append(left.items, right.items...)
	} else {
		left.keys = append(left.keys, parent.keys[keyIdx])
		left.keys = append(left.keys, right.keys...)
		left.children = append(left.children, right.children...)
	}
	parent.keys = append(parent.keys[:keyIdx], parent.keys[keyIdx+1:]...)
	parent.children = append(parent.children[:keyIdx+1], parent.children[keyIdx+2:]...)
}
