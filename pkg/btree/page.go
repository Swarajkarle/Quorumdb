package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// PageSize is the fixed on-disk size of every page (superblocks and tree nodes).
	PageSize = 4096

	// SuperblockMagic identifies QuorumDB storage files ("QRDB").
	SuperblockMagic uint32 = 0x51524442

	// FormatVersion is the on-disk storage format version.
	FormatVersion uint32 = 1

	// NodeMagic identifies a B+Tree node page ("QN").
	NodeMagic uint16 = 0x514E

	// NodeHeaderSize is the fixed header size at the start of every node page.
	NodeHeaderSize = 20

	// MaxKeySize is the maximum allowed key length in bytes.
	MaxKeySize = 512

	// MaxValueSize is the maximum allowed value length in bytes.
	// Sized so that two maximum-size entries always fit within one 4KB leaf page,
	// guaranteeing every split produces two valid pages.
	MaxValueSize = 1500

	// superblockFixedSize is the number of fixed bytes before the inline free list.
	// magic(4) + version(4) + generation(8) + rootPageID(8) + nextPageID(8) + itemCount(8) + freeCount(4) + crc32(4) = 48.
	superblockFixedSize = 48

	// MaxInlineFreePages is the maximum number of freed page IDs stored directly in a superblock.
	MaxInlineFreePages = (PageSize - superblockFixedSize) / 8

	// minFillBytes is the target minimum payload bytes before attempting rebalance on delete.
	minFillBytes = (PageSize - NodeHeaderSize) * 2 / 5
)

// PageID identifies a 4KB page in the database file.
// Pages 0 and 1 are reserved for dual superblocks; tree nodes start at PageID 2.
type PageID uint64

const (
	InvalidPageID   PageID = 0
	FirstDataPageID PageID = 2
	SuperblockPage0 PageID = 0
	SuperblockPage1 PageID = 1
)

// PageType identifies the role of a B+Tree page.
type PageType uint8

const (
	LeafPage     PageType = 1
	InternalPage PageType = 2
)

var (
	ErrKeyNotFound       = errors.New("key not found")
	ErrKeyEmpty          = errors.New("key cannot be empty")
	ErrKeyTooLarge       = errors.New("key exceeds maximum size")
	ErrValueTooLarge     = errors.New("value exceeds maximum size")
	ErrCorruptSuperblock = errors.New("corrupt superblock")
	ErrCorruptPage       = errors.New("corrupt node page")
	ErrInvalidVersion    = errors.New("unsupported storage format version")
)

// Superblock holds atomic commit metadata for a generation of the CoW B+Tree.
type Superblock struct {
	Magic      uint32
	Version    uint32
	Generation uint64
	RootPageID PageID
	NextPageID PageID
	ItemCount  uint64
	FreePages  []PageID
}

func (sb *Superblock) Serialize() ([]byte, error) {
	if len(sb.FreePages) > MaxInlineFreePages {
		return nil, fmt.Errorf("free page list (%d) exceeds superblock capacity (%d)", len(sb.FreePages), MaxInlineFreePages)
	}

	buf := make([]byte, PageSize)
	binary.LittleEndian.PutUint32(buf[0:4], sb.Magic)
	binary.LittleEndian.PutUint32(buf[4:8], sb.Version)
	binary.LittleEndian.PutUint64(buf[8:16], sb.Generation)
	binary.LittleEndian.PutUint64(buf[16:24], uint64(sb.RootPageID))
	binary.LittleEndian.PutUint64(buf[24:32], uint64(sb.NextPageID))
	binary.LittleEndian.PutUint64(buf[32:40], sb.ItemCount)
	binary.LittleEndian.PutUint32(buf[40:44], uint32(len(sb.FreePages)))

	offset := 44
	for _, pid := range sb.FreePages {
		binary.LittleEndian.PutUint64(buf[offset:offset+8], uint64(pid))
		offset += 8
	}

	// CRC32 stored at the last 4 bytes of the fixed header? Wait: let's store CRC32 at bytes [PageSize-4 : PageSize]
	// so fixed header stays contiguous at [0:44] and free pages start at 44, ending well before PageSize-4.
	// Wait: (4096 - 48) / 8 = 506, 44 + 506*8 = 4092, leaving [4092:4096] for CRC32!
	checksum := crc32.ChecksumIEEE(buf[:PageSize-4])
	binary.LittleEndian.PutUint32(buf[PageSize-4:PageSize], checksum)
	return buf, nil
}

func DeserializeSuperblock(data []byte) (*Superblock, error) {
	if len(data) != PageSize {
		return nil, fmt.Errorf("%w: unexpected size %d", ErrCorruptSuperblock, len(data))
	}

	expectedCRC := binary.LittleEndian.Uint32(data[PageSize-4 : PageSize])
	actualCRC := crc32.ChecksumIEEE(data[:PageSize-4])
	if expectedCRC != actualCRC {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCorruptSuperblock)
	}

	magic := binary.LittleEndian.Uint32(data[0:4])
	if magic != SuperblockMagic {
		return nil, fmt.Errorf("%w: invalid magic 0x%x", ErrCorruptSuperblock, magic)
	}

	version := binary.LittleEndian.Uint32(data[4:8])
	if version != FormatVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrInvalidVersion, version, FormatVersion)
	}

	freeCount := int(binary.LittleEndian.Uint32(data[40:44]))
	if freeCount > MaxInlineFreePages {
		return nil, fmt.Errorf("%w: invalid free page count %d", ErrCorruptSuperblock, freeCount)
	}

	sb := &Superblock{
		Magic:      magic,
		Version:    version,
		Generation: binary.LittleEndian.Uint64(data[8:16]),
		RootPageID: PageID(binary.LittleEndian.Uint64(data[16:24])),
		NextPageID: PageID(binary.LittleEndian.Uint64(data[24:32])),
		ItemCount:  binary.LittleEndian.Uint64(data[32:40]),
		FreePages:  make([]PageID, freeCount),
	}

	offset := 44
	for i := 0; i < freeCount; i++ {
		sb.FreePages[i] = PageID(binary.LittleEndian.Uint64(data[offset : offset+8]))
		offset += 8
	}

	return sb, nil
}

// Item represents a key-value entry in a leaf page.
type Item struct {
	Key   []byte
	Value []byte
}

func leafItemSize(keyLen, valLen int) int {
	return 2 + keyLen + 4 + valLen
}

func internalKeySize(keyLen int) int {
	return 2 + keyLen + 8
}

// Node represents an in-memory B+Tree page (leaf or internal).
type Node struct {
	id       PageID
	pageType PageType
	items    []Item   // used by LeafPage
	keys     [][]byte // separator keys used by InternalPage
	children []PageID // child PageIDs used by InternalPage (len == len(keys)+1)
}

func NewLeafNode(id PageID) *Node {
	return &Node{
		id:       id,
		pageType: LeafPage,
		items:    make([]Item, 0),
	}
}

func NewInternalNode(id PageID) *Node {
	return &Node{
		id:       id,
		pageType: InternalPage,
		keys:     make([][]byte, 0),
		children: make([]PageID, 0),
	}
}

func (n *Node) CloneWithID(newID PageID) *Node {
	c := &Node{
		id:       newID,
		pageType: n.pageType,
	}
	if n.pageType == LeafPage {
		c.items = make([]Item, len(n.items))
		for i, it := range n.items {
			k := make([]byte, len(it.Key))
			copy(k, it.Key)
			v := make([]byte, len(it.Value))
			copy(v, it.Value)
			c.items[i] = Item{Key: k, Value: v}
		}
	} else {
		c.keys = make([][]byte, len(n.keys))
		for i, k := range n.keys {
			kc := make([]byte, len(k))
			copy(kc, k)
			c.keys[i] = kc
		}
		c.children = make([]PageID, len(n.children))
		copy(c.children, n.children)
	}
	return c
}

// PayloadBytes returns the number of serialized payload bytes (excluding NodeHeaderSize).
func (n *Node) PayloadBytes() int {
	if n.pageType == LeafPage {
		size := 0
		for _, it := range n.items {
			size += leafItemSize(len(it.Key), len(it.Value))
		}
		return size
	}
	size := len(n.children) * 8
	for _, k := range n.keys {
		size += 2 + len(k)
	}
	return size
}

// SerializedSize returns the total bytes required to serialize this node.
func (n *Node) SerializedSize() int {
	return NodeHeaderSize + n.PayloadBytes()
}

func (n *Node) FindKey(key []byte) (int, bool) {
	low, high := 0, len(n.items)
	for low < high {
		mid := (low + high) / 2
		cmp := bytes.Compare(n.items[mid].Key, key)
		if cmp == 0 {
			return mid, true
		} else if cmp < 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low, false
}

func (n *Node) FindChildIndex(key []byte) int {
	low, high := 0, len(n.keys)
	for low < high {
		mid := (low + high) / 2
		if bytes.Compare(key, n.keys[mid]) < 0 {
			high = mid
		} else {
			low = mid + 1
		}
	}
	return low
}

func (n *Node) Serialize() ([]byte, error) {
	if n.SerializedSize() > PageSize {
		return nil, fmt.Errorf("node %d serialized size %d exceeds page size %d", n.id, n.SerializedSize(), PageSize)
	}

	buf := make([]byte, PageSize)
	binary.LittleEndian.PutUint16(buf[0:2], NodeMagic)
	buf[2] = byte(n.pageType)
	buf[3] = 0 // flags

	var count uint16
	if n.pageType == LeafPage {
		count = uint16(len(n.items))
	} else {
		count = uint16(len(n.keys))
	}
	binary.LittleEndian.PutUint16(buf[4:6], count)
	binary.LittleEndian.PutUint16(buf[6:8], 0)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(n.id))
	// buf[16:20] is reserved for CRC32 computed at the end.

	offset := NodeHeaderSize
	if n.pageType == LeafPage {
		for _, it := range n.items {
			binary.LittleEndian.PutUint16(buf[offset:offset+2], uint16(len(it.Key)))
			offset += 2
			copy(buf[offset:offset+len(it.Key)], it.Key)
			offset += len(it.Key)
			binary.LittleEndian.PutUint32(buf[offset:offset+4], uint32(len(it.Value)))
			offset += 4
			copy(buf[offset:offset+len(it.Value)], it.Value)
			offset += len(it.Value)
		}
	} else {
		if len(n.children) != len(n.keys)+1 {
			return nil, fmt.Errorf("internal node %d invariant violated: %d keys, %d children", n.id, len(n.keys), len(n.children))
		}
		for _, k := range n.keys {
			binary.LittleEndian.PutUint16(buf[offset:offset+2], uint16(len(k)))
			offset += 2
			copy(buf[offset:offset+len(k)], k)
			offset += len(k)
		}
		for _, cid := range n.children {
			binary.LittleEndian.PutUint64(buf[offset:offset+8], uint64(cid))
			offset += 8
		}
	}

	// Compute CRC32 over header[0:16] and payload[20:PageSize].
	h := crc32.NewIEEE()
	_, _ = h.Write(buf[0:16])
	_, _ = h.Write(buf[20:PageSize])
	binary.LittleEndian.PutUint32(buf[16:20], h.Sum32())

	return buf, nil
}

func DeserializeNode(data []byte) (*Node, error) {
	if len(data) != PageSize {
		return nil, fmt.Errorf("%w: unexpected size %d", ErrCorruptPage, len(data))
	}

	magic := binary.LittleEndian.Uint16(data[0:2])
	if magic != NodeMagic {
		return nil, fmt.Errorf("%w: invalid magic 0x%x", ErrCorruptPage, magic)
	}

	expectedCRC := binary.LittleEndian.Uint32(data[16:20])
	h := crc32.NewIEEE()
	_, _ = h.Write(data[0:16])
	_, _ = h.Write(data[20:PageSize])
	if h.Sum32() != expectedCRC {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCorruptPage)
	}

	pageType := PageType(data[2])
	count := int(binary.LittleEndian.Uint16(data[4:6]))
	pageID := PageID(binary.LittleEndian.Uint64(data[8:16]))

	node := &Node{
		id:       pageID,
		pageType: pageType,
	}

	offset := NodeHeaderSize
	switch pageType {
	case LeafPage:
		node.items = make([]Item, count)
		for i := 0; i < count; i++ {
			if offset+2 > PageSize {
				return nil, fmt.Errorf("%w: truncated key length", ErrCorruptPage)
			}
			kLen := int(binary.LittleEndian.Uint16(data[offset : offset+2]))
			offset += 2
			if offset+kLen+4 > PageSize {
				return nil, fmt.Errorf("%w: truncated key", ErrCorruptPage)
			}
			key := make([]byte, kLen)
			copy(key, data[offset:offset+kLen])
			offset += kLen

			vLen := int(binary.LittleEndian.Uint32(data[offset : offset+4]))
			offset += 4
			if offset+vLen > PageSize {
				return nil, fmt.Errorf("%w: truncated value", ErrCorruptPage)
			}
			val := make([]byte, vLen)
			copy(val, data[offset:offset+vLen])
			offset += vLen

			node.items[i] = Item{Key: key, Value: val}
		}
	case InternalPage:
		node.keys = make([][]byte, count)
		for i := 0; i < count; i++ {
			if offset+2 > PageSize {
				return nil, fmt.Errorf("%w: truncated separator key length", ErrCorruptPage)
			}
			kLen := int(binary.LittleEndian.Uint16(data[offset : offset+2]))
			offset += 2
			if offset+kLen > PageSize {
				return nil, fmt.Errorf("%w: truncated separator key", ErrCorruptPage)
			}
			key := make([]byte, kLen)
			copy(key, data[offset:offset+kLen])
			offset += kLen
			node.keys[i] = key
		}
		numChildren := count + 1
		if offset+numChildren*8 > PageSize {
			return nil, fmt.Errorf("%w: truncated child pointers", ErrCorruptPage)
		}
		node.children = make([]PageID, numChildren)
		for i := 0; i < numChildren; i++ {
			node.children[i] = PageID(binary.LittleEndian.Uint64(data[offset : offset+8]))
			offset += 8
		}
	default:
		return nil, fmt.Errorf("%w: unknown page type %d", ErrCorruptPage, pageType)
	}

	return node, nil
}
