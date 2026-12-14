# QuorumDB

**QuorumDB** is a Raft-based distributed key-value database engine written in Go, powered by a crash-safe Copy-on-Write (CoW) B+Tree storage engine.

## Features

- **Crash-Safe CoW B+Tree Storage (`pkg/btree`)**: 4KB page engine with dual alternating superblocks, CRC32-IEEE checksums on every superblock and data page, byte-balanced splits/merges, ordered range/prefix scans, and CoW free-page reclamation.
- **Raft Consensus (`pkg/cluster`)**: Linearizable writes and membership changes backed by `hashicorp/raft` and `hashicorp/raft-boltdb/v2`, with replicated peer HTTP metadata for accurate client leader redirects.
- **Rich Key-Value Primitives**: `Put`, `Get`, `Delete`, `Scan` (range & prefix), atomic `CompareAndSet`, and atomic `Batch` transactions.
- **Consistency Modes**:
  - **Linearizable Reads**: Leader barrier reads (`GET /kv`, `GET /kv/scan`).
  - **Stale Follower Reads**: Low-latency local reads (`?stale=true`).
- **Observability & Cloud-Native**: `/healthz`, `/readyz`, `/status`, Prometheus `/metrics`, multi-stage `Dockerfile`, `docker-compose.yml`, Helm charts (`charts/quorumdb-single`, `charts/quorumdb-ha`), and plain Kubernetes manifests (`deploy/k8s/`).
- **Interactive Shell & CLI (`quorumctl`)**: Readline REPL and one-shot CLI with automatic leader redirect following.

## Architecture

```mermaid
flowchart LR
    Client["Client / quorumctl"] -->|HTTP REST| API["HTTP API Server"]
    API -->|Linearizable / Stale Read| DB["DB Engine"]
    API -->|Put / Delete / CAS / Batch| Raft["Raft Consensus"]
    Raft -->|Replicate Logs| Peers["Follower Nodes"]
    Raft -->|Commit & Apply| FSM["FSM + Peer Registry"]
    FSM --> DB
    DB --> BTree["CoW B+Tree (4KB Pages + Dual Superblock)"]
```

See [docs/architecture.md](docs/architecture.md) for details.

## Quick Start

### Build from Source

Requires Go 1.23+.

```bash
make build
make test-race
```

### Single-Node Mode

```bash
./bin/quorumdb --node-id=node1 --data-dir=./data/node1 --bootstrap=true
```

In another terminal:

```bash
# Using curl
curl -X PUT "http://127.0.0.1:8081/kv?key=hello&value=world"
curl "http://127.0.0.1:8081/kv?key=hello"
curl "http://127.0.0.1:8081/kv/scan?prefix=he"

# Using quorumctl CLI or interactive REPL
./bin/quorumctl --server=http://127.0.0.1:8081 put user:1 alice
./bin/quorumctl --server=http://127.0.0.1:8081 get user:1
./bin/quorumctl --server=http://127.0.0.1:8081
```

### 3-Node Cluster with Docker Compose

```bash
docker compose up --build -d
curl -s http://127.0.0.1:8081/raft/config
```

### Kubernetes Deployment

- **Plain manifests**: `kubectl apply -f deploy/k8s/`
- **Helm single-node**: `helm install mydb ./charts/quorumdb-single`
- **Helm HA (3+ voters)**: `helm install mydb ./charts/quorumdb-ha --set voters.replicas=3`

See [docs/operations.md](docs/operations.md) for local multi-node, Docker, and Kubernetes guides.

## HTTP API Overview

| Method | Endpoint | Description |
|--------|----------|-------------|
| `PUT` | `/kv?key=<k>&value=<v>` | Store key-value pair (or value in request body) |
| `GET` | `/kv?key=<k>` | Linearizable read (`?stale=true` for follower read) |
| `DELETE` | `/kv?key=<k>` | Delete key |
| `GET` | `/kv/scan` | Ordered range (`start`, `end`) or prefix (`prefix`) scan |
| `POST` | `/kv/cas` | Atomic Compare-And-Set |
| `POST` | `/kv/batch` | Atomic multi-key Put/Delete batch |
| `GET` | `/status` | Node, Raft, and B+Tree status |
| `GET` | `/healthz` / `/readyz` | Kubernetes liveness and readiness probes |
| `GET` | `/metrics` | Prometheus metrics |
| `GET` | `/raft/config` | Cluster membership |
| `GET` | `/raft/stats` | Raft engine stats |
| `POST` | `/raft/snapshot` | Trigger manual Raft snapshot |
| `POST` | `/join` / `/remove` | Add or remove cluster members |

See [docs/api.md](docs/api.md) for full request/response specifications.

## Project Structure

```text
QuorumDB/
├── cmd/
│   ├── quorumdb/          # Database server entrypoint, config flags, auto-join
│   └── quorumctl/         # Interactive REPL & CLI client
├── pkg/
│   ├── btree/             # Crash-safe 4KB CoW B+Tree storage engine
│   ├── db/                # Thread-safe DB wrapper, CAS, batch, snapshot/restore
│   ├── cluster/           # HashiCorp Raft node, FSM, peer metadata, snapshots
│   ├── api/               # HTTP REST server, health probes, Prometheus metrics
│   ├── client/            # Go HTTP client with automatic leader redirects
│   └── config/            # YAML, environment variable, and default config loader
├── charts/
│   ├── quorumdb-single/   # Single-node Helm chart
│   └── quorumdb-ha/       # High-availability Helm chart
├── deploy/k8s/            # Plain Kubernetes manifests
├── docs/                  # Architecture, API, and Operations guides
├── tests/                 # End-to-end distributed Raft & API integration tests
├── Dockerfile
└── docker-compose.yml
```

## License

MIT License — see [LICENSE](LICENSE).
