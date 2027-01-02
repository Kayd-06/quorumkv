# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2027-01-02

### Added
- **PR #16 — TLA+ Specification**: Formal TLA+ specification (`spec/quorumkv.tla`) with TLC model checking in CI and nightly runs, documentation, and a counterexample reproducing the seed-1097 membership-rollback bug.
- **PR #17 — MVCC Storage**: Revisioned key-value storage, historical reads, and replicated compaction.
- **PR #18 — Transactions**: Atomic multi-key transactions and snapshot-isolated read-only transactions.
- **PR #19 — MVCC API**: Revisions, historical reads, transactions, and compaction exposed through gRPC, the HTTP gateway, the Go client, and `qkvctl` (`get --rev`, `scan --rev`, `txn`, `compact`).
- **PR #20 — MVCC Verification & Benchmarks**: Deterministic simulation, Porcupine and multi-process Jepsen checks for transactions and compaction, plus MVCC benchmarks.
- **PR #21 — Replication Pipelining**: Per-follower `Progress` states (`StateProbe`, `StateReplicate`, `StateSnapshot`) and pipelined `AppendEntries` within a bounded in-flight window.
- **PR #22 — Flow Control & Backpressure**: Bounded proposal queue and uncommitted-entry size. Dropped writes return gRPC `ResourceExhausted` or HTTP 429 with `Retry-After`. The Go client retries with jittered exponential backoff while reusing the same session sequence number. New metrics report dropped proposals, uncommitted bytes, and per-follower progress state.
- **PR #23 — Pipelining Benchmarks**: Reproducible same-binary comparison of pipelining on and off (`bench/run_pipelining.sh`) on 3- and 5-node clusters. Under WAN-like latency, pipelining increased throughput by 1.55x–1.88x with 8–64 clients. On loopback LAN it was neutral to slightly slower, likely because WAL `fsync` dominates the round trip (not profiled). These repeated results supersede the earlier single-run, cross-commit measurement.

### Fixed
- **PR #15 — Release Workflow Action Pins**: Corrected invalid GitHub Actions commit pins for `sigstore/cosign-installer`, `docker/setup-qemu-action`, and `docker/metadata-action`. This fix was made for, and included in, the published v0.1.0 release but was not previously listed here.

### Compatibility & Format Changes
- **Snapshot format**: v0.2.0 writes `QKV3` snapshots and reads `QKV1`, `QKV2`, and `QKV3` snapshots. v0.1.0 cannot read `QKV3` snapshots. Back up the data directory before upgrading; downgrading is not supported after v0.2.0 writes new snapshots or the new transaction and compaction log entries (`OpTxn`, `OpCompact`). Upgrade all nodes together.
- **Overloaded writes**: Writes that previously waited for space in the proposal queue are now rejected immediately when the queue or uncommitted-entry limit is reached. Clients should retry these errors with backoff.
- **New `quorumkv` flags**:
  - `--proposal-queue-size`: maximum buffered proposals before rejecting writes (default 256).
  - `--max-uncommitted-bytes`: maximum uncommitted proposal payload bytes on the leader (default 16 MiB).
  - `--max-inflight-msgs`: maximum in-flight pipelined `AppendEntries` per follower (default 0, meaning the Raft default of 256; 1 disables pipelining).
  - `--max-inflight-bytes`: maximum in-flight pipelined `AppendEntries` bytes per follower (default 0, meaning the Raft default of 8 MiB).
- **New `qkvctl` commands and flags**: `get --rev`, `scan --rev`, `txn`, and `compact`.

## [0.1.0] - 2027-01-01

First tagged release candidate of **quorumkv**, a distributed linearizable key-value store built on a from-scratch Go Raft implementation (PRs #1–#6).

### Highlights by PR
- **PR #1 — Raft Core & Deterministic Simulator**: Step/Ready Raft state machine (`raft/`) with leader election, PreVote, log replication, fast conflict backtracking, and a 1,200-seed deterministic fault-injecting simulator (`sim/`).
- **PR #2 — Crash-Safe WAL & Snapshots**: Segmented CRC32C write-ahead log (`wal/`) with torn-tail recovery, atomic snapshots, `InstallSnapshot` RPC, log compaction, and WAL fuzzing.
- **PR #3 — KV State Machine, Server, Client & CLI**: `Put`, `Get`, `Delete`, `CompareAndSwap`, and `Scan` over gRPC and HTTP/JSON; exactly-once client sessions (`ClientID`, `SeqNum`); `ReadIndex`, opt-in `LeaderLease`, and opt-in `Stale` reads; Prometheus `/metrics`; `quorumkv` and `qkvctl` binaries; Docker Compose.
- **PR #4 — Live Membership Changes & Leadership Transfer**: Raft §4.1 single-server `AddMember`/`RemoveMember`, non-voting learners with automatic catch-up promotion, `TimeoutNow` leadership transfer, `--join`, and 1,200-seed membership simulation (including fixing the seed 1097 post-compaction `recomputeConfState` rollback bug).
- **PR #5 — Jepsen-Style Porcupine Verification & Benchmarks**: Real N=5 multi-process chaos harness (`jepsen/`) with zero-root per-link TCP `ProxyMesh`, Porcupine `KVModel` and `RegisterModel` (with pending-forever indeterminate op modeling), honest `LeaderLease` clock-skew counterexample (`TestJepsenLeaseReadClockSkew`), leader proposal & ReadIndex batching (5-node PUT conc=64 `1,236 → 10,596 ops/s`, 8.57x), and reproducible 3-/5-node benchmarks (`bench/`).
- **PR #6 — Interactive 3D Cluster Visualizer, Docs Site, Release Pipeline & Governance**:
  - Embedded zero-CDN Three.js 3D orbital telemetry console (`ui/`, served via `quorumkv --ui-addr` and 5-node `cmd/qkvdemo`) streamed over real Raft SSE events (`/debug/raft-events`, `/debug/raft-state`), with clickable 3D link partitioning, node kill/restart, live KV writes, leadership transfer, membership controls, per-node replicated log view, and reduced-motion/SVG fallback.
  - mdBook documentation site (`docs/`) deployed to GitHub Pages via `.github/workflows/docs.yml`.
  - Release pipeline (`.goreleaser.yaml`, `.github/workflows/release.yml`) for linux/darwin amd64/arm64 binaries, multi-arch `ghcr.io/kayd-06/quorumkv` image, SPDX SBOMs, keyless Cosign signing, GitHub build-provenance attestations, and CI snapshot dry-run asset validation.
  - Repository governance: `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, issue/PR templates, and Dependabot.
