# quorumkv

A distributed key-value store built on a from-scratch Go implementation of the Raft consensus protocol (Ongaro & Ousterhout, 2014), backed by a segmented CRC32C write-ahead log, atomic snapshots, and a deterministic fault-injecting network simulator.

No third-party consensus libraries (such as `etcd/raft` or `hashicorp/raft`) are used for the Raft core.

## Architecture

- **`raft/` — Deterministic Raft state machine**
  - **`RawNode`** exposes a single-threaded `Tick()` / `Step(msg)` / `Propose(data)` / `Ready()` / `Advance(rd)` API with zero goroutines and zero wall-clock reads, allowing exact deterministic replay.
  - **`Node`** wraps `RawNode` with a background loop that persists durable state to `Storage`, sends RPCs over `Transport`, and delivers committed normal entries and installed snapshots in log order on `ApplyCh() <-chan ApplyMsg`.
  - **Consensus features**:
    - Randomized election timeouts in `[ElectionTick, 2*ElectionTick)`.
    - **PreVote** extension (Raft dissertation section 9.6) to prevent partitioned nodes from disrupting an active leader or inflating cluster terms on rejoin.
    - **AppendEntries** consistency checks with **fast conflict backoff** (`ConflictTerm` / `ConflictIndex`, Raft section 5.3).
    - **Current-term commit rule** (Raft section 5.4.2 / Figure 8) plus leader no-op entry on election (section 8).
    - **`InstallSnapshot` RPC** so lagging followers whose `nextIndex` falls behind the leader's compacted log base catch up via snapshot. (Full snapshots are transmitted in a single RPC; chunked streaming for multi-gigabyte snapshots is not implemented in PR #2.)
  - **Pluggable interfaces**: `Storage` (implemented by `MemoryStorage` and on-disk `wal.Store`) and `Transport`.

- **`wal/` — Segmented WAL & atomic snapshots (`raft.Storage`)**
  - **Record framing**: big-endian `[4B length][4B CRC32C][payload]` records for `HardState` (term, vote, commit), log `Entry`, and `Compact` anchors.
  - **Segment rotation & compaction**: automatically rotates WAL segments at `Options.SegmentSize` and safely deletes obsolete closed segments after `Compact()` / `ApplySnapshot()` once the current `HardState` and compaction anchor are durably written to the active segment.
  - **Crash recovery & corruption detection**:
    - Truncates a torn/partial tail record at EOF of the final segment back to the last valid record boundary and fsyncs.
    - Refuses to start (`wal.ErrCorrupted`) on any CRC32C mismatch, invalid framing, corrupted snapshot, or mid-log truncation in a non-final segment.
  - **Atomic snapshots**: writes `<term>-<index>.snap.tmp`, fsyncs the temp file, closes, atomically renames to `.snap`, and fsyncs the snapshot directory.
  - **Durability semantics (`fsync` & group commit)**:
    - `Sync: true` (default): `Save`, `Append`, `SetHardState`, `SaveSnapshot`, `ApplySnapshot`, and `Compact` block until `fsync` completes (Raft Figure 2 durability).
    - `GroupCommit: true` (default when `Sync: true`): concurrent writers arriving while an `fsync` is in flight are coalesced into the next single `write` + `fsync` cycle; every caller still waits until its own batch is durably synced.
    - `Sync: false`: writes go to the OS page cache without `fsync` (for benchmarking or simulated-disk experiments only; unsynced writes may be lost on crash/power loss).

- **`sim/` — Deterministic network and fault simulator**
  - Seeded `*rand.Rand` event loop with deterministic message delivery ordering.
  - Injects message drops, variable delivery delays (reordering), duplicates, symmetric and asymmetric network partitions, node crashes/restarts (reloading from `SimulatedDisk` or real on-disk `wal.Store`), "lose unsynced writes" crash faults, and periodic log compaction with `InstallSnapshot` catch-up.
  - Checks all four Raft safety invariants after every single step:
    1. **Election Safety** — at most one leader per term across the entire run.
    2. **Log Matching** — matching `(index, term)` implies identical prefixes across all non-compacted overlapping log ranges.
    3. **Leader Completeness** — every committed entry appears in the log or snapshot of every leader of equal or higher commit term.
    4. **State Machine Safety** — no two nodes ever apply different entries or mismatched snapshot digests at the same log index.
  - Verifies **Liveness** after healing partitions and restarting crashed nodes: a leader is elected, a new command commits, and all nodes converge.

## Measured Numbers

Measured in a Linux x86_64 container (8 vCPUs, Intel Xeon, `go1.27.3` — container filesystem/overlay backing, not bare-metal NVMe):

- **Deterministic simulation sweep**: 1,200 seeds (3-node and 5-node clusters, `PreVote=true/false`, compaction every 8 entries, unsynced-write crashes, partitions, drops/dupes/delays), **2,216,260 Raft steps checked**, **10,136 compactions**, **7,007 snapshots sent**, **1,124 snapshots installed**, **3,120 unsynced-write crashes**, **0 invariant violations** (15.0s normal, ~161s with `-race`).
- **WAL decoder fuzzing**: `FuzzDecodeRecord` ran **344,348 executions** in 10s with 0 crashes or failures.
- **WAL benchmarks** (128-byte entry payload + HardState):
  - `BenchmarkWALAppendFsync` (fsync per batch): **111.4 µs/op** (~8,973 batches/sec), 601 B/op, 3 allocs/op.
  - `BenchmarkWALAppendNoSync` (no fsync): **1.35 µs/op** (~741,290 batches/sec), 638 B/op, 3 allocs/op.
  - `BenchmarkWALRecovery10k` (10,000 × 128B entries): **3.35 ms/op**, 5.36 MB/op.
  - `BenchmarkSnapshotInstall` (64 KiB atomic snapshot + dir fsync + WAL anchor): **616.1 µs/op** (~1,623 installs/sec), 141.7 KB/op.
- **Election time distribution** (500 seeds each, `ElectionTick=10`, `PreVote=true`, 1-tick RTT):
  - 3-node cluster: `p50 = 16`, `p95 = 20`, `p99 = 21`, `max = 29` simulated ticks.
  - 5-node cluster: `p50 = 15`, `p95 = 18`, `p99 = 20`, `max = 28` simulated ticks.
- **In-memory 3-node simulator throughput** (no faults, invariant checker disabled):
  - Batched (50 proposals/tick, 10,000 committed entries): **24,282 entries/sec** (412 ms).

## Running Tests

```bash
# Build and static analysis
go build ./...
go vet ./...
staticcheck ./...

# Unit tests with race detector (raft + wal)
go test -race -v ./raft/... ./wal/...

# Fuzz WAL record decoder (bounded)
go test -fuzz=FuzzDecodeRecord -fuzztime=10s ./wal/...

# Short simulation suite (100 seeds)
go test -race -short -v ./sim/...

# Full simulation suite (1,200 seeds + election/throughput measurements)
go test -v -timeout 10m ./sim/...

# Benchmarks
go test -bench=. -benchmem -run=^$ ./wal/...
go test -bench=BenchmarkSimCommitThroughput -benchmem -run=^$ ./sim/...
```

## Roadmap

- **PR #1 (merged)**: Core Raft engine (`raft/`) and deterministic fault-injecting simulation harness (`sim/`).
- **PR #2 (current)**: Segmented CRC32C write-ahead log (`wal/`), atomic snapshots, `InstallSnapshot` RPC, log compaction, WAL fuzzing, and extended simulator.
- **PR #3**: Key-value state machine, gRPC/HTTP API, Go client, linearizable reads via `ReadIndex` and leader leases, and session-based deduplication for exactly-once writes.
- **PR #4**: Joint-consensus or single-server membership changes.
- **PR #5**: Linearizability verification with Porcupine under real multi-process fault injection (Jepsen-style) plus benchmarks.
- **PR #6**: Interactive cluster visualizer dashboard, documentation site, and signed release.

## License

Apache-2.0. See [LICENSE](LICENSE).
