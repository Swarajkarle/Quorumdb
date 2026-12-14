# QuorumDB Operations Guide

## Running a Local 3-Node Cluster

```bash
# Terminal 1 (bootstrap node)
./bin/quorumdb \
  --node-id=node1 \
  --data-dir=./data/node1 \
  --raft-addr=127.0.0.1:7001 \
  --http-addr=:8081 \
  --http-advertise=http://127.0.0.1:8081 \
  --bootstrap=true

# Terminal 2 (auto-joins node1)
./bin/quorumdb \
  --node-id=node2 \
  --data-dir=./data/node2 \
  --raft-addr=127.0.0.1:7002 \
  --http-addr=:8082 \
  --http-advertise=http://127.0.0.1:8082 \
  --seeds=http://127.0.0.1:8081

# Terminal 3 (auto-joins node1)
./bin/quorumdb \
  --node-id=node3 \
  --data-dir=./data/node3 \
  --raft-addr=127.0.0.1:7003 \
  --http-addr=:8083 \
  --http-advertise=http://127.0.0.1:8083 \
  --seeds=http://127.0.0.1:8081
```

Verify membership:

```bash
./bin/quorumctl --server=http://127.0.0.1:8081 members
```

## Docker Compose

```bash
docker compose up --build -d
curl -s http://127.0.0.1:8081/raft/config
```

## Kubernetes Deployment

### Option A: Plain Manifests (`deploy/k8s/`)

```bash
kubectl apply -f deploy/k8s/namespace.yaml
kubectl apply -f deploy/k8s/services.yaml
kubectl apply -f deploy/k8s/statefulset.yaml
kubectl apply -f deploy/k8s/pdb.yaml
```

### Option B: Helm Charts

```bash
# Single-node (development)
helm install mydb ./charts/quorumdb-single

# High-availability 3-node cluster
helm install mydb ./charts/quorumdb-ha --set voters.replicas=3

# Scale up to 5 voters
helm upgrade mydb ./charts/quorumdb-ha --set voters.replicas=5
```

## Configuration Precedence

Settings resolve in the following order (later overrides earlier):
1. Built-in defaults
2. YAML file (`--config path/to/config.yaml`)
3. Environment variables (`QUORUMDB_*`)
4. CLI flags (`--node-id`, `--data-dir`, etc.)
