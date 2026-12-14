# QuorumDB Architecture

QuorumDB is a distributed key-value database engine written in Go that pairs a crash-safe Copy-on-Write (CoW) B+Tree storage engine with HashiCorp Raft consensus.

## System Overview

```mermaid
flowchart LR
    Client["Client / quorumctl"] -->|HTTP REST| API["HTTP API Server"]
    API -->|Reads: Barrier + Local B+Tree| DB["DB Engine"]
    API -->|Writes: Put/Delete/CAS/Batch| Raft["Raft Consensus Node"]
    Raft -->|Log Replication| Peers["Peer Raft Nodes"]
    Raft -->|Committed Log Apply| FSM["FSM + Peer HTTP Registry"]
    FSM -->|CoW Transactions| DB
    DB --> BTree["CoW B+Tree (4KB Pages + Dual Superblock)"]
```

## Storage Engine (`pkg/btree`)

### 4KB Page Layout
- **Pages 0 and 1 (Dual Superblocks)**:
  - Stores magic (`0x51524442` / `"QRDB"`), format version, monotonic `Generation`, `RootPageID`, `NextPageID`, `ItemCount`, inline `FreePages`, and a trailing `CRC32-IEEE` checksum.
  - Commits alternate between slot `0` and slot `1` (`generation % 2`). On startup, both superblocks are validated by CRC32 and the highest valid generation is selected.
- **Data Pages (`PageID >= 2`)**:
  - Every `LeafPage` and `InternalPage` starts with a 20-byte header containing node magic (`0x514E`), page type, item/key count, self `PageID`, and a full-page `CRC32-IEEE` checksum.
  - Parent pointers are intentionally omitted from on-disk pages to eliminate cascading child rewrites during CoW path copying.

### Copy-on-Write Commit Protocol
1. `BeginTx()` snapshots the active superblock metadata in memory.
2. Modified or split pages are cloned onto newly allocated page IDs (popped from `FreePages` or appended at `NextPageID`); original committed pages remain untouched on disk.
3. `CommitTx()` writes all dirty pages, calls `fsync`, writes the inactive superblock slot with `Generation + 1`, and calls `fsync` again.
4. Freed pages from the transaction are recorded in the new superblock's `FreePages` list for reuse in subsequent transactions.

### Key/Value Sizing & Split Guarantee
- `MaxKeySize = 512` bytes, `MaxValueSize = 1500` bytes.
- Because `2 * (6 + 512 + 1500) = 4036 <= 4076` (4KB page payload), any single insertion or update that overflows a leaf page is mathematically guaranteed to split into two valid pages.

## Consensus & Replication (`pkg/cluster`)

- **Raft Log & Stable Store**: Backed by `hashicorp/raft-boltdb/v2`.
- **FSM Commands**: `CmdPut`, `CmdDelete`, `CmdCompareAndSet`, `CmdBatch`, `CmdSetPeerMeta`, and `CmdRemovePeerMeta`.
- **Snapshots**: Streams `[4-byte metadata length][peer HTTP metadata JSON][synced B+Tree file]` into `raft.SnapshotSink` and restores atomically via temp-file + `os.Rename`.
- **Leader HTTP Discovery**: Nodes replicate their `http_advertise` address through Raft (`CmdSetPeerMeta`), enabling accurate `409 Conflict` leader redirects (`leader_http`) across heterogeneous ports in local clusters, Docker, and Kubernetes.

## Consistency Model

- **Writes (`PUT`, `DELETE`, `POST /kv/cas`, `POST /kv/batch`)**: Linearizable. Handled only by the Raft leader and acknowledged after quorum commit + FSM application.
- **Leader Reads (`GET /kv`, `GET /kv/scan`)**: Linearizable. Executes `raft.Barrier(barrierTimeout)` before reading the local B+Tree.
- **Follower Reads (`?stale=true`)**: Eventually consistent. Served directly from the local node's B+Tree without a leader round-trip.
