package cluster

import (
	"encoding/json"

	"github.com/quorumdb/quorumdb/pkg/btree"
)

// CommandType identifies a replicated state machine operation.
type CommandType uint8

const (
	CmdPut CommandType = iota + 1
	CmdDelete
	CmdCompareAndSet
	CmdBatch
	CmdSetPeerMeta
	CmdRemovePeerMeta
)

// BatchOpCommand is a serializable Put or Delete mutation for CmdBatch.
type BatchOpCommand struct {
	Delete bool   `json:"delete,omitempty"`
	Key    []byte `json:"key"`
	Value  []byte `json:"value,omitempty"`
}

// Command is the Raft log payload applied to the QuorumDB FSM.
type Command struct {
	Type         CommandType      `json:"type"`
	Key          []byte           `json:"key,omitempty"`
	Value        []byte           `json:"value,omitempty"`
	Expected     []byte           `json:"expected,omitempty"`
	ExpectAbsent bool             `json:"expect_absent,omitempty"`
	Ops          []BatchOpCommand `json:"ops,omitempty"`
	NodeID       string           `json:"node_id,omitempty"`
	HTTPAddr     string           `json:"http_addr,omitempty"`
}

// EncodeCommand serializes a Command for Raft replication.
func EncodeCommand(cmd Command) ([]byte, error) {
	return json.Marshal(cmd)
}

// DecodeCommand deserializes a Raft log payload into a Command.
func DecodeCommand(data []byte) (Command, error) {
	var cmd Command
	err := json.Unmarshal(data, &cmd)
	return cmd, err
}

func (c Command) toBatchOps() []btree.BatchOp {
	ops := make([]btree.BatchOp, len(c.Ops))
	for i, op := range c.Ops {
		ops[i] = btree.BatchOp{
			Delete: op.Delete,
			Key:    op.Key,
			Value:  op.Value,
		}
	}
	return ops
}
