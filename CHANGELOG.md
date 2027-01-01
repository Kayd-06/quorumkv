# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Multi-process Jepsen-style linearizability verification (`jepsen/`) using `github.com/anishathalye/porcupine`:
  - `KVModel` (Put, Get, Delete, CAS partitioned by key) and `RegisterModel` (single-key stress), keeping timed-out/unknown-outcome operations as pending-forever (`Return = maxReturn + 1`) rather than dropping them.
  - Zero-root per-link TCP proxy mesh (`jepsen/proxy.go`) using per-node loopback source IPs (`127.0.0.101..106`) and outbound `LocalAddr` binding in `server/transport.go` for majority/minority, bridge, and leader-isolation partitions, plus link drop and delay.
  - Real N=5 OS-process chaos suite (`jepsen/harness.go`, `jepsen/jepsen_test.go`) injecting `SIGKILL`+restart, `SIGSTOP`/`SIGCONT`, network partitions, and live membership changes, asserting Porcupine linearizability for ReadIndex reads, zero lost acknowledged writes, and exactly-once CAS increments.
  - Optional `server.Config.Clock` injection for honest leader-lease clock-skew testing (`TestJepsenLeaseReadClockSkew`), capturing the expected Porcupine `Illegal` counterexample when clock drift breaks the lease assumption, plus explicit exclusion of `WithStale()` reads from linearizability checks.
  - PR `jepsen-chaos` job in `.github/workflows/ci.yml` and nightly / `workflow_dispatch` workflow in `.github/workflows/jepsen-nightly.yml`, both uploading Porcupine HTML visualizations as CI artifacts.
- Reproducible 3- and 5-node benchmark harness (`bench/main.go`) measuring throughput and p50/p99 latency for PUT, ReadIndex GET, and LeaderLease GET with `fsync=true`, with before/after results checked in at `bench/results_before_batching.csv`, `bench/results.csv`, and `bench/results.md`.

### Changed
- Leader proposal and ReadIndex batching: added `raft.RawNode.ProposeBatch` and drained up to 64 queued proposals or ReadIndex requests per `processReady()` / WAL `fsync` in `server/server.go`, improving 5-node PUT throughput at concurrency 64 from 1,236 to 10,596 ops/s (8.57x) and 3-node PUT at concurrency 32 from 2,505 to 9,215 ops/s (3.68x).

### Fixed
- Membership rollback after local compaction: `recomputeConfState` used a cached bootstrap/startup `baseConf`, so a follower that had locally compacted past committed `ConfChange` entries and later truncated a conflicting suffix reverted to the bootstrap voter set (CI seed 1097: node 2 showed voters `[1 2 3]` while its snapshot said `[2 3 4]`). The snapshot-boundary configuration is now read from storage on each recompute, and local snapshots record `ConfStateAt(index)` so they do not capture later uncommitted configuration changes. Added `TestMembershipRegressionSeed1097`.

### Added
- Live single-server cluster membership changes (Raft dissertation §4.1) in `raft/`, `wal/`, `proto/`, `server/`, `client/`, and `cmd/`:
  - `EntryConfChange` entries take effect immediately on append (with deterministic rollback on log truncation via `recomputeConfState`), carry the full resulting `ConfState` for crash-safe log-replay joins, and persist `ConfState` (`Voters`, `Learners`, `Addresses`) in `wal/` v2 snapshots (`QSN2`, backward-compatible with `QSN1`).
  - Enforces Raft §4.1 safety rules: at most one uncommitted config change at a time (`ErrConfChangePending`), requires a current-term commit before proposing a config change (`ErrNotCommittedInTerm`), and forbids removing the final voter (`ErrCannotRemoveLastVoter`).
  - Non-voting learners (`ConfChangeAddLearner`) receive log replication and snapshots without voting or counting toward quorums; `AddMember(learner=false)` automatically waits for catch-up within `CatchUpThreshold` before promoting to voter.
  - Graceful removal of followers and the current leader (leader commits its own exclusion, broadcasts `LeaderCommit`, steps down, and removed nodes shut down cleanly); non-voters are ignored on `PreVote`/`RequestVote` to prevent disruption.
  - Leadership transfer via `MsgTimeoutNow` (Raft dissertation §3.10) for graceful leader removal and rolling restarts.
  - Server `--join` flag, dynamic gRPC transport peer sync, gRPC + HTTP/JSON membership endpoints (`/v1/members`, `/v1/members/{id}/promote`, `/v1/members/{id}`, `/v1/leader/transfer`), and `qkvctl` commands (`member add [--learner]`, `member promote`, `member remove`, `member list`, `leader transfer`).
  - Extended deterministic simulator (`sim/membership_sim_test.go`) with Config Safety invariant (no disjoint majorities) verified across 1,200 seeds (1,946,805 Raft steps, 0 violations under `-race`), plus real multi-process 3->5->4->3 live membership integration test and learner catch-up / leader-removal benchmarks (`server/membership_test.go`).
- Deterministic key-value state machine (`kv/`) supporting `Put`, `Get`, `Delete`, `CompareAndSwap`, and lexicographical range/prefix `Scan`, with snapshot/restore integration and a replicated per-client session deduplication table (`(client_id, seq_num)`) for exactly-once writes across retries and leader failovers.
- Linearizable reads via Raft `ReadIndex` (heartbeat quorum leadership confirmation + wait for `applied >= readIndex`), an optional `--lease-read` leader-lease path with documented bounded clock-drift assumptions, and an explicit opt-in stale/serializable read mode (`stale=true`).
- Protobuf definitions (`proto/quorumkv.proto`) with checked-in generated Go code and a CI drift check, implementing node-to-node gRPC `RaftTransport` (including `InstallSnapshot`) and the client `KV` gRPC service.
- Server package (`server/`) and `cmd/quorumkv` binary with follower-to-leader gRPC forwarding, HTTP/JSON gateway (`/v1/kv/{key}`, `/v1/cas/{key}`, `/v1/scan`, `/v1/status`), `/healthz`, `/readyz`, and Prometheus `/metrics`.
- Go client library (`client/`) with automatic leader discovery, exponential backoff retries on leader change, automatic `(clientID, seqNum)` session tracking, and context deadlines.
- CLI tool (`cmd/qkvctl`) supporting `put`, `get [--stale]`, `del`, `cas`, `scan`, and `status`, plus a multi-stage `Dockerfile` and 3-node `docker-compose.yml`.
- Extended deterministic simulator (`sim/kv_sim_test.go`) asserting exactly-once CAS increments and non-stale `ReadIndex` reads under faults, plus real 3-process localhost integration tests (leader kill mid-write, restart and snapshot catch-up) and cluster benchmarks under `server/`.
- Segmented append-only WAL (`wal/`) implementing `raft.Storage` with length-framed CRC32C records, segment rotation, group-commit `fsync` batching, torn-tail truncation on restart, and mid-log corruption detection (`ErrCorrupted`).
- Atomic snapshot files (`temp -> fsync -> rename -> dir fsync`), `Snapshot` metadata (`Index`, `Term`, `ConfState`), `InstallSnapshot` RPC, and safe obsolete-segment deletion on log compaction.
- `FuzzDecodeRecord` fuzz test and WAL/snapshot benchmarks (`fsync` vs `no-sync`, 10k-entry recovery, 64 KiB snapshot install).
- Extended deterministic simulator (`sim/`) with `SimulatedDisk` ("lose unsynced writes" crash faults), real-disk `wal.Store` crash-recovery test, periodic compaction, lagging-follower `InstallSnapshot` catch-up, and 1,200-seed invariant verification under `-race`.
- From-scratch deterministic Raft consensus core (`raft/`) with `RawNode` (`Tick`/`Step`/`Propose`/`Ready`/`Advance`) and `Node` (`ApplyCh`).
- Randomized election timeouts, PreVote extension, AppendEntries fast conflict backoff, and current-term commit enforcement.
- Table-driven unit tests, benchmarks, and pinned GitHub Actions CI (`go vet`, `staticcheck`, proto drift check, `-race`, and simulation seeds).
