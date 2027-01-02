# Architecture

quorumkv follows a clean layered architecture where the Raft state machine is completely decoupled from I/O, enabling both deterministic simulation and production gRPC/WAL execution on the exact same core code.

## Raft Core (`raft/`)

- **Step/Ready state machine**: `raft.RawNode` accepts `Tick()`, `Step(Message)`, `ProposeBatch([][]byte)`, `ProposeConfChange(ConfChange)`, `ReadIndex(ctx)`, and `TransferLeader(target)`, and yields `Ready` structs containing HardState, unstable entries, outbound messages, snapshots, and committed entries.
- **Election & PreVote**: Randomized election timeouts plus PreVote prevent partitioned nodes from disrupting a healthy leader's term on heal.
- **Replication Pipelining & Progress States**: Each follower or learner is tracked by a `Progress` state machine (`StateProbe`, `StateReplicate`, `StateSnapshot`). In `StateProbe`, at most one probe `AppendEntries` is in flight until the peer confirms its match index. In `StateReplicate`, the leader optimistically advances `Next` and pipelines multiple `AppendEntries` RPCs up to a bounded `Inflights` window (`MaxInflightMsgs` count, default 256; `MaxInflightBytes` payload bytes, default 8 MiB), with per-RPC batching capped by `MaxEntriesPerMsg` (64) and `MaxSizePerMsg` (1 MiB). Rejections fall back to `StateProbe` with conflict backoff, stale/reordered responses are ignored, and `StateSnapshot` pauses appends until the snapshot completes or times out. Note: `spec/quorumkv.tla` models single-suffix `AppendEntries` and does not model the leader's in-flight pipeline window; pipelining is verified by unit tests, deterministic simulation under reordering/loss, and multi-process Jepsen/Porcupine runs.
- **Leader Proposal Batching**: `ProposeBatch` appends up to 64 queued proposals in one step and broadcasts a single `AppendEntries` round, amortizing both network RTT and WAL `fsync`.
- **Live Membership Changes (Raft §4.1)**: Single-server add/remove changes take effect immediately on append (with deterministic rollback on suffix truncation via `recomputeConfState`). New nodes join as non-voting **learners**, catch up to within `CatchUpThreshold` entries, and are automatically promoted to voters.

## Write-Ahead Log & Snapshots (`wal/`)

- **Segmented WAL**: Append-only segments framed with length + CRC32C checksums. Startup recovery cleanly truncates partial/corrupt torn tails from power loss or `SIGKILL`.
- **Atomic Snapshots**: Snapshots serialize the KV state machine + client deduplication table + `ConfStateAt(index)` to a temp file, `fsync`, and atomically rename into place before compacting superseded WAL segments.

## KV State Machine & Server (`kv/`, `server/`)

- **MVCC Keyspace (`kv/`)**: Monotonic global revision counter (`Revision()`) and per-key version histories (`CreateRev`, `ModRev`, `Version`, `Tombstone`) supporting O(1) latest reads and O(log H) historical reads (`GetAt`, `ScanAt`). Snapshots use the versioned `QKV3` format (backward-compatible with `QKV2` and `QKV1` snapshots), and replicated `OpCompact` bounds historical versions independently of Raft WAL compaction.
- **Commands & Multi-Key Transactions**: `Put`, `Delete`, `CompareAndSwap`, `Compact`, and flat (non-nested) etcd-style `Txn(Compare[], Then[], Else[])` (`OpTxn`) encoded with `(ClientID, SeqNum)` for exactly-once application across leader failover and client retries. All mutations in a `Txn` share at most one revision bump; `ReadTxn` and `BeginRead` provide snapshot-isolated read-only transactions at a pinned revision.
- **Reads**: Default **ReadIndex** (heartbeat quorum confirmation, zero log writes), optional **LeaderLease** (`--lease-read`), and opt-in **Stale** follower reads (`WithStale()`).
- **Observability**: Real-time `/debug/raft-state` and `/debug/raft-events` (SSE) endpoints power the embedded 3D visualizer without polling hacks or synthetic animations.
