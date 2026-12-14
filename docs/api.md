# QuorumDB HTTP API Reference

## Key-Value Operations

### `PUT /kv?key=<key>&value=<value>` or body
Stores or updates a key-value pair via Raft consensus.

- **Query params**: `key` (required, 1–512 bytes), `value` (optional; if omitted, request body up to 1500 bytes is used).
- **Responses**:
  - `200 OK`: `{"ok":true,"key":"..."}`
  - `400 Bad Request`: invalid/oversized key or value
  - `409 Conflict`: non-leader node (`{"error":"...","leader_id":"...","leader":"...","leader_http":"..."}`)

### `GET /kv?key=<key>`
Retrieves the value for `key`.

- **Query params**:
  - `key` (required)
  - `stale=true|1` (optional; allow eventually consistent follower read)
  - `format=json` (optional; return `{"key":"...","value":"..."}` instead of raw bytes)
- **Responses**:
  - `200 OK`: raw value bytes (or JSON if `format=json`)
  - `404 Not Found`: key does not exist
  - `409 Conflict`: follower read requested without `stale=true`

### `DELETE /kv?key=<key>`
Deletes `key` via Raft consensus.

- **Responses**:
  - `200 OK`: `{"ok":true,"key":"..."}`
  - `404 Not Found`: key does not exist
  - `409 Conflict`: non-leader node

### `GET /kv/scan`
Ordered range or prefix scan over sorted B+Tree keys.

- **Query params**: `prefix`, `start` (inclusive), `end` (exclusive), `limit` (default `100`, `0` = unlimited), `stale=true|1`.
- **Response**: `{"items":[{"key":"...","value":"..."}],"count":N}`

### `POST /kv/cas`
Atomic Compare-And-Set through Raft.

```json
{
  "key": "lock:leader",
  "expected": "worker-1",
  "value": "worker-2",
  "expect_absent": false
}
```

- **Responses**:
  - `200 OK`: precondition matched and value updated
  - `412 Precondition Failed`: current value did not match `expected` (or key existed when `expect_absent=true`)
  - `409 Conflict`: non-leader node

### `POST /kv/batch`
Atomic multi-key Put/Delete batch committed in a single Raft entry and a single CoW B+Tree transaction.

```json
{
  "ops": [
    {"key": "a", "value": "1"},
    {"key": "b", "value": "2"},
    {"delete": true, "key": "old"}
  ]
}
```

## Cluster Management & Observability

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/healthz` | Process liveness check |
| `GET` | `/readyz` | Readiness check (returns `200` when a Raft leader is elected, `503` otherwise) |
| `GET` | `/status` | Node state, leader ID/addresses, Raft term/indices, and B+Tree stats |
| `GET` | `/raft/config` | Current Raft voting/non-voting cluster membership |
| `GET` | `/raft/stats` | Detailed HashiCorp Raft engine metrics |
| `POST` | `/raft/snapshot` | Trigger an immediate Raft snapshot |
| `POST` | `/join` | Add a voting member (`{"id":"...","raft_addr":"...","http_addr":"..."}`) |
| `POST` | `/remove` | Remove a member (`{"id":"..."}`) |
| `GET` | `/metrics` | Prometheus text exposition metrics |
