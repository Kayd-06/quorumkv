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

### Upgrading from v0.1.0 to v0.2.0

v0.2.0 writes `QKV3` snapshots and reads `QKV1`, `QKV2`, and `QKV3` snapshots. Back up each node's data directory and upgrade all nodes together. Downgrading to v0.1.0 is not supported once v0.2.0 has written `QKV3` snapshots or transaction and compaction log entries.

## Flow Control & Backpressure Tuning

quorumkv enforces two bounded write-path limits on the leader to keep memory bounded under overload and prevent a stalled or slow follower from exhausting heap:

| Flag / Config | Default | Effect |
|---|---:|---|
| `--proposal-queue-size` (`server.Config.ProposalQueueSize`) | `256` | Bounded buffered channel between gRPC/HTTP handlers and the Raft loop. When full, new writes fail fast instead of queueing unbounded goroutines. |
| `--max-uncommitted-bytes` (`raft.Config.MaxUncommittedEntriesSize`) | `16 MiB` | Caps aggregate payload bytes of uncommitted entries on the leader. |
| `--max-inflight-msgs` / `--max-inflight-bytes` (`raft.Config.MaxInflightMsgs` / `MaxInflightBytes`) | `256` / `8 MiB` | Caps in-flight pipelined `AppendEntries` per follower in `StateReplicate`. |
| `raft.Config.MaxSizePerMsg` / `MaxEntriesPerMsg` | `1 MiB` / `64` | Caps payload bytes and entry count per `AppendEntries` RPC. |

### Safety & Recovery Guarantees
- **Always allows at least one entry**: When uncommitted bytes is `0`, the first proposal (or batch) is always accepted even if its size exceeds `MaxUncommittedEntriesSize`, so a large single write cannot permanently deadlock the cluster.
- **Membership changes are never dropped**: `ConfChange` proposals bypass `MaxUncommittedEntriesSize` so operators can always remove a dead/slow node or rebalance membership during a write storm.
- **Client retry behavior**: Dropped proposals return `raft.ErrProposalDropped`, mapped to gRPC `codes.ResourceExhausted` and HTTP `429 Too Many Requests` with `Retry-After: 1`. The Go client (`client.Client`) automatically retries `ResourceExhausted` on the leader with jittered exponential backoff while reusing the same `(ClientID, SeqNum)`, preserving exactly-once write semantics.

### Flow-Control Prometheus Metrics
Monitor these on `GET /metrics`:
- `quorumkv_raft_proposals_dropped_total` — counter of proposals rejected by queue or uncommitted-byte limits. Sustained non-zero rates indicate write saturation or slow WAL `fsync`.
- `quorumkv_raft_uncommitted_bytes` — current uncommitted entry payload bytes on the leader.
- `quorumkv_raft_follower_progress_state{peer="<id>"}` — per-follower replication state on the leader (`0=Probe`, `1=Replicate`, `2=Snapshot`). A peer stuck in `0` or `2` points to network loss or heavy lag.

## Embedded UI Safety
- The embedded 3D visualizer (`--ui-addr`) is **read-only by default**.
- Never pass `--demo-faults` in production; it is intended strictly for local demos and fault-injection workshops.

![quorumkv 3D Visualizer — Node Failure & Recovery](assets/03-node-killed.png)
