# quorumkv

**quorumkv** is a distributed, strongly consistent key-value store written in Go on top of a from-scratch implementation of the Raft consensus algorithm.

## Key Capabilities

- **From-scratch Raft core (`raft/`)**: leader election with PreVote, log replication, conflict fast-backtracking, log compaction, `InstallSnapshot`, `ReadIndex`, single-server live membership changes (Raft §4.1), learners with auto-promotion, and `TimeoutNow` leadership transfer.
- **Crash-safe WAL & atomic snapshots (`wal/`)**: segmented CRC32C-framed write-ahead log with torn-tail recovery, fsync-on-commit, and atomic snapshot persistence.
- **Linearizable KV & exactly-once sessions (`kv/`, `server/`, `client/`)**: `Put`, `Get`, `Delete`, `CompareAndSwap`, and `Scan` over gRPC and HTTP/JSON, with client-session sequence tracking so retried writes apply at most once.
- **Formal verification (`sim/`, `jepsen/`)**: 2,400+ deterministic fault-injecting simulation seeds plus real N=5 multi-process Jepsen-style linearizability verification with Porcupine.
- **Interactive 3D cluster visualizer (`ui/`, `cmd/qkvdemo`)**: embedded, zero-CDN Three.js orbital console streamed over live Raft SSE events.

![quorumkv 3D Cluster Visualizer — Healthy 5-Node Cluster](assets/01-healthy-5node.png)
