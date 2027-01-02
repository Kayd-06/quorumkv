# Verification

quorumkv is verified at three complementary levels: formal TLA+ model checking ([`spec/`](tla-spec.md)) with TLC, deterministic in-memory simulation (`sim/`), and real multi-process Jepsen-style fault injection (`jepsen/`) checked with [Porcupine](https://github.com/anishathalye/porcupine).

## 1. Deterministic Fault-Injecting Simulation (`sim/`)

Over **2,400 randomized seeds** run on every PR with the Go race detector (`-race`):
- **1,200 core Raft seeds**: partitions, message drops/reordering/duplication, node crashes & restarts, log compaction, and snapshot installation.
- **1,200 live membership seeds**: concurrent `AddNode`, learner catch-up, auto-promotion, `RemoveNode`, leadership transfer, and crash recovery.
- **KV state-machine simulation**: concurrent clients with linearizability & durability invariants.

### Real Bug Caught & Fixed by Simulation (Seed 1097)
During PR #4 CI, seed `1097` caught a real membership-rollback bug after local compaction: `recomputeConfState` had used a cached startup `baseConf`, causing a follower that compacted past committed `ConfChange` entries and later truncated a conflicting suffix to revert to the bootstrap voter set. Fixing `recomputeConfState` to read the snapshot-boundary configuration from storage and recording `ConfStateAt(index)` in local snapshots resolved it, locked in by `TestMembershipRegressionSeed1097`.

## 2. Multi-Process Jepsen Verification with Porcupine (`jepsen/`)

- **Real N=5 OS processes** on localhost with per-node WAL/snapshot directories (`--sync=true`).
- **Zero-root per-link TCP proxy mesh** (`jepsen/proxy.go`) using per-node loopback source IPs (`127.0.0.101..106`) and outbound `LocalAddr` binding in `server/transport.go`.
- **Porcupine models**: `KVModel` (Put, Get, Delete, CAS partitioned by key) and `RegisterModel` (single-key stress). Timed-out/indeterminate operations are never dropped — they remain in the history as pending-forever (`Return = maxReturn + 1`).
- **Faults injected**: `SIGKILL`+restart, `SIGSTOP`/`SIGCONT`, majority/minority partitions (`[1,2,3]|[4,5]`), bridge partitions (`[1,2]-[3]-[4,5]`), leader isolation, and live membership changes (join + promote + remove node 6).

### Results (CI Run — 4 Histories, 21,368 Ops, 25 Fault Injections)

| Suite | Model | Consistency | Ops Checked (Unknown) | Faults Injected | Porcupine Result |
|---|---|---|---:|---:|---|
| `TestJepsenKVReadIndexFaults` | `KVModel` (3 keys) | ReadIndex | 8,255 (18) | 8 (2 SIGKILL, 1 SIGSTOP, 4 partitions, 1 membership) | `Ok` (10.5 ms) |
| `TestJepsenRegisterSingleKeyStress` | `RegisterModel` (1 key) | ReadIndex | 7,174 (15) | 7 | `Ok` (23.7 ms) |
| `TestJepsenLeaseReadUnderSIGSTOP` | `KVModel` (2 keys) | LeaderLease | 5,936 (0) | 9 leader SIGSTOP/SIGCONT | `Ok` (8.4 ms) |
| `TestJepsenLeaseReadClockSkew` | `KVModel` (1 key) | LeaderLease | 3 (0) | Leader isolation + frozen lease clock | `Illegal` (expected) |
| `TestJepsenStaleModeExcluded` | — | Stale | — | — | Excluded |

Every PR run uploads the generated Porcupine HTML visualizations as GitHub Actions artifacts, and `.github/workflows/jepsen-nightly.yml` runs extended 60s-per-scenario suites nightly.
