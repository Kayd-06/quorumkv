# Operations Guide

## Cluster Sizing
- Run an odd number of voting nodes: **3 nodes** tolerate 1 failure; **5 nodes** tolerate 2 failures.
- Keep `--sync=true` (default) in production so Raft WAL entries are `fsync`ed before acknowledging quorum.

## Health & Prometheus Metrics
Each node exposes on `--http-addr`:
- `GET /healthz` — liveness probe (`200 OK`)
- `GET /readyz` — readiness probe (`200 OK` once a leader is elected, `503` otherwise)
- `GET /metrics` — Prometheus exposition format (`quorumkv_raft_term`, `quorumkv_raft_commit_index`, `quorumkv_raft_applied_index`, `quorumkv_kv_requests_total`, `quorumkv_kv_reads_total`, `quorumkv_wal_fsyncs_total`, `quorumkv_wal_bytes_written_total`)

## Live Membership Changes & Rolling Upgrades
```bash
# Join a new node (auto-starts as learner, catches up, promotes to voter)
quorumkv --id 4 --join 10.0.0.1:7001,10.0.0.2:7001 --grpc-addr 10.0.0.4:7001 --data-dir /var/lib/quorumkv

# Transfer leadership gracefully before restarting the current leader
qkvctl --endpoints 10.0.0.1:7001 leader transfer 2

# Remove a decommissioned node
qkvctl --endpoints 10.0.0.1:7001 member remove 4
```

## Embedded UI Safety
- The embedded 3D visualizer (`--ui-addr`) is **read-only by default**.
- Never pass `--demo-faults` in production; it is intended strictly for local demos and fault-injection workshops.

![quorumkv 3D Visualizer — Node Failure & Recovery](assets/03-node-killed.png)
