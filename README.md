<div align="center">

# QuorumDB

**A Raft-replicated distributed key-value database in Go, built on a crash-safe Copy-on-Write B+Tree.**

[![Go Version](https://img.shields.io/badge/Go-1.23%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Consensus](https://img.shields.io/badge/consensus-Raft-blueviolet)](https://raft.github.io/)
[![Deploy](https://img.shields.io/badge/deploy-Docker%20%7C%20Helm%20%7C%20K8s-326CE5?logo=kubernetes&logoColor=white)](#-deployment)

[Quick Start](#-quick-start) · [Features](#-features) · [Architecture](#-architecture) · [API](#-http-api) · [Deployment](#-deployment) · [Docs](#-documentation)

</div>

---

## Why QuorumDB?

QuorumDB is a from-the-ground-up distributed database that pairs a **hand-built storage engine** with **battle-tested Raft consensus**. It is small enough to read in an afternoon, yet it covers the pieces a real system needs: durable on-disk pages, linearizable writes, membership changes, observability, and cloud-native deployment.

- **Durable by design**: every page and superblock is checksummed; a crash never leaves the tree half-written.
- **Strongly consistent**: writes and default reads are linearizable; opt into stale follower reads when latency matters more.
- **Simple to operate**: one binary, one HTTP API, health probes, Prometheus metrics, Docker and Helm included.

---

## ✨ Features

### Storage engine: CoW B+Tree (`pkg/btree`)

| Capability | Details |
|---|---|
| Page size | 4 KB pages |
| Crash safety | Copy-on-Write with **dual alternating superblocks** |
| Integrity | **CRC32-IEEE** checksums on every superblock and data page |
| Rebalancing | Byte-balanced splits and merges |
| Scans | Ordered range and prefix scans |
| Space reuse | CoW free-page reclamation |

### Consensus: Raft (`pkg/cluster`)

- Linearizable writes and membership changes via [`hashicorp/raft`](https://github.com/hashicorp/raft) and `raft-boltdb/v2`.
- Replicated peer HTTP metadata, so clients get **accurate leader redirects**.
- Manual and automatic snapshots.

### Key-value primitives

`Put` · `Get` · `Delete` · `Scan` (range and prefix) · atomic `CompareAndSet` · atomic multi-key `Batch`

### Consistency modes

| Mode | How | Trade-off |
|---|---|---|
| **Linearizable** (default) | Leader barrier read: `GET /kv`, `GET /kv/scan` | Always up to date, served by the leader |
| **Stale follower** | Add `?stale=true` | Lowest latency, may lag the leader |

### Observability and cloud-native

`/healthz` · `/readyz` · `/status` · Prometheus `/metrics` · multi-stage `Dockerfile` · `docker-compose.yml` · Helm charts · plain Kubernetes manifests

### Tooling: `quorumctl`

A readline REPL and one-shot CLI that automatically follows leader redirects.

---

## 🏗 Architecture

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

**Write path:** the API server submits the mutation to Raft → the leader replicates the log entry to a quorum → committed entries are applied by the FSM → the DB engine writes a new CoW B+Tree version and atomically flips the superblock.

**Read path:** linearizable reads take a leader barrier before reading from the DB engine; stale reads skip the barrier and read the local node directly.

Full details: [docs/architecture.md](docs/architecture.md)

---

## 🚀 Quick Start

### Prerequisites

- Go **1.23+**
- (Optional) Docker, `kubectl`, Helm

### Build and test

```bash
make build
make test-race
```

### Run a single node

```bash
./bin/quorumdb --node-id=node1 --data-dir=./data/node1 --bootstrap=true
```

### Talk to it

```bash
# curl
curl -X PUT "http://127.0.0.1:8081/kv?key=hello&value=world"
curl "http://127.0.0.1:8081/kv?key=hello"
curl "http://127.0.0.1:8081/kv/scan?prefix=he"

# quorumctl one-shot
./bin/quorumctl --server=http://127.0.0.1:8081 put user:1 alice
./bin/quorumctl --server=http://127.0.0.1:8081 get user:1

# quorumctl interactive REPL
./bin/quorumctl --server=http://127.0.0.1:8081
```

### Run a 3-node cluster

```bash
docker compose up --build -d
curl -s http://127.0.0.1:8081/raft/config
```

---

## 📡 HTTP API

| Method | Endpoint | Description |
|--------|----------|-------------|
| `PUT` | `/kv?key=<k>&value=<v>` | Store a key-value pair (or send the value in the request body) |
| `GET` | `/kv?key=<k>` | Linearizable read (`?stale=true` for follower read) |
| `DELETE` | `/kv?key=<k>` | Delete a key |
| `GET` | `/kv/scan` | Ordered range (`start`, `end`) or prefix (`prefix`) scan |
| `POST` | `/kv/cas` | Atomic Compare-And-Set |
| `POST` | `/kv/batch` | Atomic multi-key Put/Delete batch |
| `GET` | `/status` | Node, Raft, and B+Tree status |
| `GET` | `/healthz`, `/readyz` | Kubernetes liveness and readiness probes |
| `GET` | `/metrics` | Prometheus metrics |
| `GET` | `/raft/config` | Cluster membership |
| `GET` | `/raft/stats` | Raft engine stats |
| `POST` | `/raft/snapshot` | Trigger a manual Raft snapshot |
| `POST` | `/join`, `/remove` | Add or remove cluster members |

Full request/response specs: [docs/api.md](docs/api.md)

---

## ☸️ Deployment

| Target | Command |
|---|---|
| Docker Compose (3 nodes) | `docker compose up --build -d` |
| Plain Kubernetes | `kubectl apply -f deploy/k8s/` |
| Helm, single node | `helm install mydb ./charts/quorumdb-single` |
| Helm, HA (3+ voters) | `helm install mydb ./charts/quorumdb-ha --set voters.replicas=3` |

Local multi-node, Docker, and Kubernetes guides: [docs/operations.md](docs/operations.md)

---

## 📁 Project Structure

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

---

## 📚 Documentation

- [Architecture](docs/architecture.md): storage engine, Raft integration, snapshots
- [API Reference](docs/api.md): request and response specifications
- [Operations](docs/operations.md): local clusters, Docker, Kubernetes

---

## 🤝 Contributing

Contributions are welcome.

1. Fork the repo and create a feature branch.
2. Run `make test-race` and make sure everything passes.
3. Open a pull request describing the change and the motivation.

---

## 📄 License

Released under the [MIT License](LICENSE).
