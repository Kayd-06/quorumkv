# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
