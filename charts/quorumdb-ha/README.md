# quorumdb-ha Helm Chart

High-availability QuorumDB Raft cluster deployment (minimum 3 voter replicas).

```bash
helm install quorumdb ./charts/quorumdb-ha --set voters.replicas=3
```

## Scaling

```bash
helm upgrade quorumdb ./charts/quorumdb-ha --set voters.replicas=5
```
