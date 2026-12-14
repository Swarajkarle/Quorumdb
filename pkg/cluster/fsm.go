package cluster

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
	"github.com/quorumdb/quorumdb/pkg/db"
)

// FSM implements hashicorp/raft.FSM backed by QuorumDB's CoW B+Tree engine
// plus replicated peer HTTP metadata for accurate client leader redirects.
type FSM struct {
	DB *db.DB

	metaMu    sync.RWMutex
	peerAddrs map[string]string
}

// NewFSM creates an FSM bound to database.
func NewFSM(database *db.DB) *FSM {
	return &FSM{
		DB:        database,
		peerAddrs: make(map[string]string),
	}
}

// PeerHTTPAddr returns the replicated HTTP advertise address for nodeID, if known.
func (f *FSM) PeerHTTPAddr(nodeID string) string {
	f.metaMu.RLock()
	defer f.metaMu.RUnlock()
	return f.peerAddrs[nodeID]
}

// AllPeerHTTPAddrs returns a copy of all known nodeID -> HTTP address mappings.
func (f *FSM) AllPeerHTTPAddrs() map[string]string {
	f.metaMu.RLock()
	defer f.metaMu.RUnlock()
	out := make(map[string]string, len(f.peerAddrs))
	for k, v := range f.peerAddrs {
		out[k] = v
	}
	return out
}

// Apply applies a committed Raft log entry to the database or peer metadata.
func (f *FSM) Apply(l *raft.Log) interface{} {
	cmd, err := DecodeCommand(l.Data)
	if err != nil {
		return err
	}

	switch cmd.Type {
	case CmdPut:
		return f.DB.Put(cmd.Key, cmd.Value)
	case CmdDelete:
		return f.DB.Delete(cmd.Key)
	case CmdCompareAndSet:
		return f.DB.CompareAndSet(cmd.Key, cmd.Expected, cmd.Value, cmd.ExpectAbsent)
	case CmdBatch:
		return f.DB.ApplyBatch(cmd.toBatchOps())
	case CmdSetPeerMeta:
		f.metaMu.Lock()
		if f.peerAddrs == nil {
			f.peerAddrs = make(map[string]string)
		}
		if cmd.NodeID != "" && cmd.HTTPAddr != "" {
			f.peerAddrs[cmd.NodeID] = cmd.HTTPAddr
		}
		f.metaMu.Unlock()
		return nil
	case CmdRemovePeerMeta:
		f.metaMu.Lock()
		delete(f.peerAddrs, cmd.NodeID)
		f.metaMu.Unlock()
		return nil
	default:
		return fmt.Errorf("unknown command type: %d", cmd.Type)
	}
}

// Snapshot creates a point-in-time snapshot of peer metadata and the database file.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	meta := f.AllPeerHTTPAddrs()
	return &fsmSnapshot{
		db:   f.DB,
		meta: meta,
	}, nil
}

// Restore replaces the local database and peer metadata from a Raft snapshot stream.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer func() {
		_ = rc.Close()
	}()

	var lenBuf [4]byte
	if _, err := io.ReadFull(rc, lenBuf[:]); err != nil {
		return fmt.Errorf("read snapshot metadata header: %w", err)
	}
	metaLen := binary.LittleEndian.Uint32(lenBuf[:])
	if metaLen > 10*1024*1024 {
		return fmt.Errorf("snapshot metadata too large: %d bytes", metaLen)
	}

	metaBytes := make([]byte, metaLen)
	if _, err := io.ReadFull(rc, metaBytes); err != nil {
		return fmt.Errorf("read snapshot metadata: %w", err)
	}

	var restoredMeta map[string]string
	if err := json.Unmarshal(metaBytes, &restoredMeta); err != nil {
		return fmt.Errorf("decode snapshot metadata: %w", err)
	}

	if err := f.DB.RestoreFrom(rc); err != nil {
		return err
	}

	f.metaMu.Lock()
	if restoredMeta == nil {
		restoredMeta = make(map[string]string)
	}
	f.peerAddrs = restoredMeta
	f.metaMu.Unlock()
	return nil
}

type fsmSnapshot struct {
	db   *db.DB
	meta map[string]string
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	metaBytes, err := json.Marshal(s.meta)
	if err != nil {
		_ = sink.Cancel()
		return err
	}

	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(metaBytes)))
	if _, err := sink.Write(lenBuf[:]); err != nil {
		_ = sink.Cancel()
		return err
	}
	if _, err := sink.Write(metaBytes); err != nil {
		_ = sink.Cancel()
		return err
	}
	if err := s.db.SnapshotTo(sink); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}
