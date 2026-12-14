package cluster

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// Config configures a Raft consensus node in QuorumDB.
type Config struct {
	NodeID             string
	RaftAddr           string
	RaftAdvertise      string
	HTTPAdvertise      string
	DataDir            string
	Bootstrap          bool
	SnapshotInterval   time.Duration
	SnapshotThreshold  uint64
	HeartbeatTimeout   time.Duration
	ElectionTimeout    time.Duration
	CommitTimeout      time.Duration
	LeaderLeaseTimeout time.Duration
	LogOutput          io.Writer
}

// Node wraps a HashiCorp Raft instance and its associated QuorumDB FSM.
type Node struct {
	cfg       Config
	raft      *raft.Raft
	fsm       *FSM
	logStore  *raftboltdb.BoltStore
	stabStore *raftboltdb.BoltStore
	transport *raft.NetworkTransport
}

// StartNode initializes Raft storage, network transport, and consensus loop.
func StartNode(cfg Config, fsm *FSM) (*Node, error) {
	if cfg.NodeID == "" {
		return nil, errors.New("node_id is required")
	}
	if cfg.RaftAddr == "" {
		return nil, errors.New("raft_addr is required")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("data_dir is required")
	}

	raftDir := filepath.Join(cfg.DataDir, "raft")
	if err := os.MkdirAll(raftDir, 0o755); err != nil {
		return nil, err
	}

	rcfg := raft.DefaultConfig()
	rcfg.LocalID = raft.ServerID(cfg.NodeID)
	if cfg.SnapshotInterval > 0 {
		rcfg.SnapshotInterval = cfg.SnapshotInterval
	} else {
		rcfg.SnapshotInterval = 30 * time.Second
	}
	if cfg.SnapshotThreshold > 0 {
		rcfg.SnapshotThreshold = cfg.SnapshotThreshold
	} else {
		rcfg.SnapshotThreshold = 8192
	}
	if cfg.HeartbeatTimeout > 0 {
		rcfg.HeartbeatTimeout = cfg.HeartbeatTimeout
		if rcfg.LeaderLeaseTimeout > rcfg.HeartbeatTimeout {
			rcfg.LeaderLeaseTimeout = rcfg.HeartbeatTimeout
		}
	}
	if cfg.ElectionTimeout > 0 {
		rcfg.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.CommitTimeout > 0 {
		rcfg.CommitTimeout = cfg.CommitTimeout
	}
	if cfg.LeaderLeaseTimeout > 0 {
		rcfg.LeaderLeaseTimeout = cfg.LeaderLeaseTimeout
	}
	if cfg.LogOutput != nil {
		rcfg.LogOutput = cfg.LogOutput
	} else {
		rcfg.LogOutput = io.Discard
	}

	stableStore, err := raftboltdb.NewBoltStore(filepath.Join(raftDir, "stable.bolt"))
	if err != nil {
		return nil, fmt.Errorf("open stable bolt store: %w", err)
	}
	logStore, err := raftboltdb.NewBoltStore(filepath.Join(raftDir, "log.bolt"))
	if err != nil {
		_ = stableStore.Close()
		return nil, fmt.Errorf("open log bolt store: %w", err)
	}
	snaps, err := raft.NewFileSnapshotStore(raftDir, 3, rcfg.LogOutput)
	if err != nil {
		_ = logStore.Close()
		_ = stableStore.Close()
		return nil, fmt.Errorf("open snapshot store: %w", err)
	}

	var advAddr net.Addr
	if cfg.RaftAdvertise != "" {
		resolved, err := net.ResolveTCPAddr("tcp", cfg.RaftAdvertise)
		if err != nil {
			_ = logStore.Close()
			_ = stableStore.Close()
			return nil, fmt.Errorf("resolve raft_advertise %q: %w", cfg.RaftAdvertise, err)
		}
		advAddr = resolved
	}

	transport, err := raft.NewTCPTransport(cfg.RaftAddr, advAddr, 5, 10*time.Second, rcfg.LogOutput)
	if err != nil {
		_ = logStore.Close()
		_ = stableStore.Close()
		return nil, fmt.Errorf("start raft tcp transport: %w", err)
	}

	r, err := raft.NewRaft(rcfg, fsm, logStore, stableStore, snaps, transport)
	if err != nil {
		_ = transport.Close()
		_ = logStore.Close()
		_ = stableStore.Close()
		return nil, fmt.Errorf("create raft instance: %w", err)
	}

	n := &Node{
		cfg:       cfg,
		raft:      r,
		fsm:       fsm,
		logStore:  logStore,
		stabStore: stableStore,
		transport: transport,
	}

	if cfg.Bootstrap {
		hasState, err := raft.HasExistingState(logStore, stableStore, snaps)
		if err != nil {
			_ = n.Shutdown()
			return nil, err
		}
		if !hasState {
			configuration := raft.Configuration{
				Servers: []raft.Server{{
					ID:      raft.ServerID(cfg.NodeID),
					Address: transport.LocalAddr(),
				}},
			}
			if err := r.BootstrapCluster(configuration).Error(); err != nil {
				_ = n.Shutdown()
				return nil, fmt.Errorf("bootstrap cluster: %w", err)
			}
		}
	}

	return n, nil
}

// NodeID returns this node's configured Raft server ID.
func (n *Node) NodeID() string {
	return n.cfg.NodeID
}

// LocalRaftAddr returns the transport's advertised Raft address.
func (n *Node) LocalRaftAddr() string {
	return string(n.transport.LocalAddr())
}

// HTTPAdvertise returns this node's configured HTTP advertise address.
func (n *Node) HTTPAdvertise() string {
	return n.cfg.HTTPAdvertise
}

// Raft returns the underlying HashiCorp Raft instance.
func (n *Node) Raft() *raft.Raft {
	return n.raft
}

// FSM returns the node's state machine.
func (n *Node) FSM() *FSM {
	return n.fsm
}

// IsLeader returns true if this node is currently the Raft leader.
func (n *Node) IsLeader() bool {
	return n.raft.State() == raft.Leader
}

// State returns the node's current Raft role string ("Leader", "Follower", "Candidate", "Shutdown").
func (n *Node) State() string {
	return n.raft.State().String()
}

// Leader returns the current Raft leader's address and server ID.
func (n *Node) Leader() (raft.ServerAddress, raft.ServerID) {
	return n.raft.LeaderWithID()
}

// LeaderHTTPAddr resolves the advertised HTTP address for the current leader, if known.
func (n *Node) LeaderHTTPAddr() string {
	_, leaderID := n.raft.LeaderWithID()
	if leaderID == "" {
		return ""
	}
	if string(leaderID) == n.cfg.NodeID && n.cfg.HTTPAdvertise != "" {
		return n.cfg.HTTPAdvertise
	}
	return n.fsm.PeerHTTPAddr(string(leaderID))
}

// WaitForLeader blocks until a leader is elected or timeout elapses.
func (n *Node) WaitForLeader(timeout time.Duration) (raft.ServerAddress, raft.ServerID, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		addr, id := n.raft.LeaderWithID()
		if addr != "" && id != "" {
			return addr, id, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return "", "", errors.New("timed out waiting for raft leader")
}

// RegisterSelfHTTPAddr publishes this node's HTTP advertise address through Raft
// once it is the leader (used after bootstrap).
func (n *Node) RegisterSelfHTTPAddr(timeout time.Duration) error {
	if n.cfg.HTTPAdvertise == "" {
		return nil
	}
	return n.Apply(Command{
		Type:     CmdSetPeerMeta,
		NodeID:   n.cfg.NodeID,
		HTTPAddr: n.cfg.HTTPAdvertise,
	}, timeout)
}

// AddVoter adds a voting member to the Raft cluster and records its optional HTTP address.
func (n *Node) AddVoter(id, raftAddr, httpAddr string) error {
	f := n.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(raftAddr), 0, 0)
	if err := f.Error(); err != nil {
		return err
	}
	if httpAddr != "" {
		_ = n.Apply(Command{
			Type:     CmdSetPeerMeta,
			NodeID:   id,
			HTTPAddr: httpAddr,
		}, 5*time.Second)
	}
	return nil
}

// RemoveServer removes a server from the Raft cluster and clears its peer metadata.
func (n *Node) RemoveServer(id string) error {
	f := n.raft.RemoveServer(raft.ServerID(id), 0, 0)
	if err := f.Error(); err != nil {
		return err
	}
	_ = n.Apply(Command{
		Type:   CmdRemovePeerMeta,
		NodeID: id,
	}, 5*time.Second)
	return nil
}

// Apply replicates cmd through Raft and returns any Raft or FSM application error.
func (n *Node) Apply(cmd Command, timeout time.Duration) error {
	payload, err := EncodeCommand(cmd)
	if err != nil {
		return err
	}
	f := n.raft.Apply(payload, timeout)
	if err := f.Error(); err != nil {
		return err
	}
	if respErr, ok := f.Response().(error); ok && respErr != nil {
		return respErr
	}
	return nil
}

// Barrier ensures all preceding committed logs have been applied to the local FSM.
func (n *Node) Barrier(timeout time.Duration) error {
	return n.raft.Barrier(timeout).Error()
}

// Snapshot triggers an immediate Raft snapshot.
func (n *Node) Snapshot() error {
	return n.raft.Snapshot().Error()
}

// Shutdown gracefully stops Raft, transport, and underlying BoltDB stores.
func (n *Node) Shutdown() error {
	var errs []error
	if n.raft != nil {
		if err := n.raft.Shutdown().Error(); err != nil {
			errs = append(errs, err)
		}
	}
	if n.transport != nil {
		if err := n.transport.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if n.logStore != nil {
		if err := n.logStore.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if n.stabStore != nil {
		if err := n.stabStore.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
