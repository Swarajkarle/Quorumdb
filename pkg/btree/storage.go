package btree

import (
	"fmt"
	"io"
	"os"
	"sync"
)

// Storage manages crash-safe Copy-on-Write 4KB page storage with dual superblocks.
type Storage struct {
	mu   sync.RWMutex
	path string
	file *os.File

	sb    *Superblock
	cache map[PageID]*Node

	// Active write transaction state
	txActive    bool
	txSnapshot  *Superblock
	txNodes     map[PageID]*Node
	txAllocated map[PageID]struct{}
	txFreed     []PageID
	txExtraFree []PageID
}

// OpenStorage opens or initializes a CoW B+Tree storage file at path.
func OpenStorage(path string) (*Storage, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o666)
	if err != nil {
		return nil, err
	}

	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}

	s := &Storage{
		path:  path,
		file:  file,
		cache: make(map[PageID]*Node),
	}

	if info.Size() == 0 {
		if err := s.initNewFile(); err != nil {
			_ = file.Close()
			return nil, err
		}
	} else {
		if err := s.recoverSuperblock(); err != nil {
			_ = file.Close()
			return nil, err
		}
	}

	return s, nil
}

func (s *Storage) initNewFile() error {
	root := NewLeafNode(FirstDataPageID)
	if err := s.writePage(root); err != nil {
		return err
	}

	sb := &Superblock{
		Magic:      SuperblockMagic,
		Version:    FormatVersion,
		Generation: 1,
		RootPageID: FirstDataPageID,
		NextPageID: FirstDataPageID + 1,
		ItemCount:  0,
		FreePages:  nil,
	}

	// Write initial superblock to both slots 0 and 1 so either page is valid.
	sbBytes, err := sb.Serialize()
	if err != nil {
		return err
	}
	if err := writeAtFull(s.file, sbBytes, int64(SuperblockPage0)*PageSize); err != nil {
		return err
	}
	if err := writeAtFull(s.file, sbBytes, int64(SuperblockPage1)*PageSize); err != nil {
		return err
	}
	if err := s.file.Sync(); err != nil {
		return err
	}

	s.sb = sb
	s.cache[root.id] = root
	return nil
}

func (s *Storage) recoverSuperblock() error {
	buf0 := make([]byte, PageSize)
	buf1 := make([]byte, PageSize)

	_, err0 := s.file.ReadAt(buf0, int64(SuperblockPage0)*PageSize)
	_, err1 := s.file.ReadAt(buf1, int64(SuperblockPage1)*PageSize)

	var sb0, sb1 *Superblock
	if err0 == nil || err0 == io.EOF {
		sb0, _ = DeserializeSuperblock(buf0)
	}
	if err1 == nil || err1 == io.EOF {
		sb1, _ = DeserializeSuperblock(buf1)
	}

	switch {
	case sb0 != nil && sb1 != nil:
		if sb0.Generation >= sb1.Generation {
			s.sb = sb0
		} else {
			s.sb = sb1
		}
	case sb0 != nil:
		s.sb = sb0
	case sb1 != nil:
		s.sb = sb1
	default:
		return fmt.Errorf("%w: neither superblock page 0 nor 1 is valid", ErrCorruptSuperblock)
	}

	return nil
}

// ReloadHeader refreshes the active superblock from disk and clears clean cache
// if the committed generation changed externally.
func (s *Storage) ReloadHeader() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.txActive {
		return nil
	}

	prevGen := uint64(0)
	if s.sb != nil {
		prevGen = s.sb.Generation
	}
	if err := s.recoverSuperblock(); err != nil {
		return err
	}
	if s.sb.Generation != prevGen {
		s.cache = make(map[PageID]*Node)
	}
	return nil
}

// Close closes the underlying file, aborting any uncommitted transaction.
func (s *Storage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.txActive {
		s.abortLocked()
	}
	return s.file.Close()
}

// Sync flushes the file to stable storage.
func (s *Storage) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file.Sync()
}

func (s *Storage) RootPageID() PageID {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sb.RootPageID
}

func (s *Storage) ItemCount() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sb.ItemCount
}

func (s *Storage) Generation() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sb.Generation
}

func (s *Storage) NextPageID() PageID {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sb.NextPageID
}

func (s *Storage) FreePageCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.sb.FreePages) + len(s.txExtraFree)
}

// GetNode fetches a node by PageID from tx overlay, cache, or disk.
func (s *Storage) GetNode(id PageID) (*Node, error) {
	s.mu.RLock()
	if s.txActive {
		if n, ok := s.txNodes[id]; ok {
			s.mu.RUnlock()
			return n, nil
		}
	}
	if n, ok := s.cache[id]; ok {
		s.mu.RUnlock()
		return n, nil
	}
	s.mu.RUnlock()

	node, err := s.readPage(id)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	if _, ok := s.cache[id]; !ok {
		s.cache[id] = node
	}
	s.mu.Unlock()

	return node, nil
}

func (s *Storage) BeginTx() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.txActive {
		return fmt.Errorf("transaction already active")
	}

	snapFree := make([]PageID, len(s.sb.FreePages))
	copy(snapFree, s.sb.FreePages)
	s.txSnapshot = &Superblock{
		Magic:      s.sb.Magic,
		Version:    s.sb.Version,
		Generation: s.sb.Generation,
		RootPageID: s.sb.RootPageID,
		NextPageID: s.sb.NextPageID,
		ItemCount:  s.sb.ItemCount,
		FreePages:  snapFree,
	}
	s.txActive = true
	s.txNodes = make(map[PageID]*Node)
	s.txAllocated = make(map[PageID]struct{})
	s.txFreed = nil
	return nil
}

func (s *Storage) AbortTx() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.abortLocked()
}

func (s *Storage) abortLocked() {
	if !s.txActive {
		return
	}
	s.sb = s.txSnapshot
	s.txSnapshot = nil
	s.txActive = false
	s.txNodes = nil
	s.txAllocated = nil
	s.txFreed = nil
}

// CommitTx writes all dirty CoW pages, syncs, writes the alternating superblock,
// syncs again, and promotes transaction state into the clean cache.
func (s *Storage) CommitTx() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.txActive {
		return fmt.Errorf("no active transaction")
	}

	// Write all modified/allocated pages first while the previous superblock remains intact.
	for _, node := range s.txNodes {
		if err := s.writePage(node); err != nil {
			s.abortLocked()
			return err
		}
	}

	if len(s.txNodes) > 0 {
		if err := s.file.Sync(); err != nil {
			s.abortLocked()
			return err
		}
	}

	// Append freed pages to the free pool for future transactions.
	allFree := make([]PageID, 0, len(s.sb.FreePages)+len(s.txExtraFree)+len(s.txFreed))
	allFree = append(allFree, s.sb.FreePages...)
	allFree = append(allFree, s.txExtraFree...)
	allFree = append(allFree, s.txFreed...)

	if len(allFree) > MaxInlineFreePages {
		s.sb.FreePages = allFree[:MaxInlineFreePages]
		s.txExtraFree = allFree[MaxInlineFreePages:]
	} else {
		s.sb.FreePages = allFree
		s.txExtraFree = nil
	}

	s.sb.Generation++
	sbBytes, err := s.sb.Serialize()
	if err != nil {
		s.abortLocked()
		return err
	}

	// Alternate between superblock slot 0 and slot 1.
	slot := int64(s.sb.Generation%2) * PageSize
	if err := writeAtFull(s.file, sbBytes, slot); err != nil {
		s.abortLocked()
		return err
	}
	if err := s.file.Sync(); err != nil {
		s.abortLocked()
		return err
	}

	// Promote tx writes into cache and evict freed pages.
	for _, fid := range s.txFreed {
		delete(s.cache, fid)
	}
	for pid, node := range s.txNodes {
		s.cache[pid] = node
	}

	s.txSnapshot = nil
	s.txActive = false
	s.txNodes = nil
	s.txAllocated = nil
	s.txFreed = nil
	return nil
}

// allocPageLocked allocates a page ID from free pool or bumps NextPageID.
func (s *Storage) allocPageLocked() PageID {
	if n := len(s.txExtraFree); n > 0 {
		pid := s.txExtraFree[n-1]
		s.txExtraFree = s.txExtraFree[:n-1]
		return pid
	}
	if n := len(s.sb.FreePages); n > 0 {
		pid := s.sb.FreePages[n-1]
		s.sb.FreePages = s.sb.FreePages[:n-1]
		return pid
	}
	pid := s.sb.NextPageID
	s.sb.NextPageID++
	return pid
}

// AllocateLeaf allocates a brand new leaf node in the active transaction.
func (s *Storage) AllocateLeaf() (*Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.txActive {
		return nil, fmt.Errorf("no active transaction")
	}
	pid := s.allocPageLocked()
	n := NewLeafNode(pid)
	s.txNodes[pid] = n
	s.txAllocated[pid] = struct{}{}
	return n, nil
}

// AllocateInternal allocates a brand new internal node in the active transaction.
func (s *Storage) AllocateInternal() (*Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.txActive {
		return nil, fmt.Errorf("no active transaction")
	}
	pid := s.allocPageLocked()
	n := NewInternalNode(pid)
	s.txNodes[pid] = n
	s.txAllocated[pid] = struct{}{}
	return n, nil
}

// CloneForWrite returns a writable copy of node using Copy-on-Write.
// If the node was already allocated inside the current transaction, it is returned directly.
func (s *Storage) CloneForWrite(node *Node) (*Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.txActive {
		return nil, fmt.Errorf("no active transaction")
	}
	if _, owned := s.txAllocated[node.id]; owned {
		return node, nil
	}

	newID := s.allocPageLocked()
	clone := node.CloneWithID(newID)
	s.txNodes[newID] = clone
	s.txAllocated[newID] = struct{}{}
	s.txFreed = append(s.txFreed, node.id)
	return clone, nil
}

// FreeNode marks a page ID as obsolete in the active transaction.
func (s *Storage) FreeNode(id PageID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.txActive || id < FirstDataPageID {
		return
	}
	if _, owned := s.txAllocated[id]; owned {
		delete(s.txNodes, id)
		delete(s.txAllocated, id)
		s.sb.FreePages = append(s.sb.FreePages, id)
		return
	}
	s.txFreed = append(s.txFreed, id)
}

func (s *Storage) SetRootPageID(id PageID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sb.RootPageID = id
}

func (s *Storage) AdjustItemCount(delta int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if delta < 0 {
		d := uint64(-delta)
		if s.sb.ItemCount >= d {
			s.sb.ItemCount -= d
		} else {
			s.sb.ItemCount = 0
		}
	} else {
		s.sb.ItemCount += uint64(delta)
	}
}

func (s *Storage) readPage(id PageID) (*Node, error) {
	if id < FirstDataPageID {
		return nil, fmt.Errorf("%w: invalid page id %d", ErrCorruptPage, id)
	}
	offset := int64(id) * PageSize
	buf := make([]byte, PageSize)
	n, err := s.file.ReadAt(buf, offset)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if n != PageSize {
		return nil, fmt.Errorf("%w: short read on page %d (%d/%d bytes)", ErrCorruptPage, id, n, PageSize)
	}
	return DeserializeNode(buf)
}

func (s *Storage) writePage(node *Node) error {
	data, err := node.Serialize()
	if err != nil {
		return err
	}
	offset := int64(node.id) * PageSize
	return writeAtFull(s.file, data, offset)
}

func writeAtFull(f *os.File, data []byte, offset int64) error {
	total := 0
	for total < len(data) {
		n, err := f.WriteAt(data[total:], offset+int64(total))
		if err != nil {
			return err
		}
		total += n
	}
	return nil
}
