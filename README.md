# quorumkv

A distributed key-value store built on a from-scratch Go implementation of the Raft consensus protocol (Ongaro & Ousterhout, 2014), verified with a deterministic fault-injecting network simulator.

No third-party consensus libraries (such as `etcd/raft` or `hashicorp/raft`) are used for the Raft core.

## Architecture

- **`raft/` — Deterministic Raft state machine**
  - **`RawNode`** exposes a single-threaded `Tick()` / `Step(msg)` / `Propose(data)` / `Ready()` / `Advance(rd)` API with zero goroutines and zero wall-clock reads, allowing exact deterministic replay.
  - **`Node`** wraps `RawNode` with a background loop that persists durable state to `Storage`, sends RPCs over `Transport`, and delivers committed normal entries in log order on `ApplyCh() <-chan ApplyMsg`.
  - **Consensus features**:
    - Randomized election timeouts in `[ElectionTick, 2*ElectionTick)`.
    - **PreVote** extension (Raft dissertation section 9.6) to prevent partitioned nodes from disrupting an active leader or inflating cluster terms on rejoin.
    - **AppendEntries** consistency checks with **fast conflict backoff** (`ConflictTerm` / `ConflictIndex`, Raft section 5.3).
    - **Current-term commit rule** (Raft section 5.4.2 / Figure 8) plus leader no-op entry on election (section 8).
  - **Pluggable interfaces**: `Storage` (backed by `MemoryStorage` today; WAL + snapshots in PR #2) and `Transport`.

- **`sim/` — Deterministic network and fault simulator**
  - Seeded `*rand.Rand` event loop with deterministic message delivery ordering.
  - Injects message drops, variable delivery delays (reordering), duplicates, symmetric and asymmetric network partitions, and node crashes/restarts (preserving durable `MemoryStorage` while resetting volatile state).
  - Checks all four Raft safety invariants after every single step:
    1. **Election Safety** — at most one leader per term across the entire run.
    2. **Log Matching** — matching `(index, term)` implies identical log prefixes across all nodes.
    3. **Leader Completeness** — every committed entry appears in the log of every leader of equal or higher commit term.
    4. **State Machine Safety** — no two nodes ever apply different entries at the same log index, and every node applies strictly sequentially.
  - Verifies **Liveness** after healing partitions and restarting crashed nodes: a leader is elected, a new command commits, and all nodes converge.

## Measured Numbers

Measured on an 8-vCPU Linux x86_64 host (`go1.27.3`, `Intel Xeon`):

- **Simulation sweep**: 1,200 seeds (3-node and 5-node clusters, both `PreVote=true` and `PreVote=false`, chaos faults + heal liveness), **1,969,744 Raft steps checked**, **0 invariant violations** (5.20s normal, 52.34s with `-race`).
- **Election time distribution** (500 seeds each, `ElectionTick=10`, `PreVote=true`, 1-tick RTT):
  - 3-node cluster: `p50 = 16`, `p95 = 20`, `p99 = 21`, `max = 29` simulated ticks.
  - 5-node cluster: `p50 = 15`, `p95 = 18`, `p99 = 20`, `max = 28` simulated ticks.
- **In-memory 3-node simulator throughput** (no faults, invariant checker disabled for measurement):
  - Batched (50 proposals/tick, 10,000 committed entries): **33,933 entries/sec** (295 ms).
  - `BenchmarkSimCommitThroughput` (1 proposal/tick): **6,874 ns/op**, 4,141 B/op, 53 allocs/op.

## Running Tests

```bash
# Build and static analysis
go build ./...
go vet ./...
staticcheck ./...

# Unit tests with race detector
go test -race -v ./raft/...

# Short simulation suite (100 seeds)
go test -race -short -v ./sim/...

# Full simulation suite (1,200 seeds + election/throughput measurements)
go test -v -timeout 10m ./sim/...

# Throughput benchmark
go test -bench=BenchmarkSimCommitThroughput -benchmem -run=^$ ./sim/...
```

## Roadmap

- **PR #1 (current)**: Core Raft engine (`raft/`) and deterministic fault-injecting simulation harness (`sim/`).
- **PR #2**: Write-ahead log (WAL) persistence, snapshots, and log compaction.
- **PR #3**: Key-value state machine, gRPC/HTTP API, Go client, linearizable reads via `ReadIndex` and leader leases, and session-based deduplication for exactly-once writes.
- **PR #4**: Joint-consensus or single-server membership changes.
- **PR #5**: Linearizability verification with Porcupine under real multi-process fault injection (Jepsen-style) plus benchmarks.
- **PR #6**: Interactive cluster visualizer dashboard, documentation site, and signed release.

## License

Apache-2.0. See [LICENSE](LICENSE).
