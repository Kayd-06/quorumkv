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

## 3. MVCC transactions and historical reads

`TestKVSimRandomizedTxnAndCompaction` runs randomized multi-key transfers and replicated MVCC compaction on a 5-node deterministic cluster with drops, duplicates, and leader crashes. The local run covered **40 seeds**, **640 transfer steps**, **157 compactions**, and **0 violations**. Every live replica is checked at every retained revision for balance conservation, and a transfer counter detects double application.

`MVCCModel` checks atomic compare/then/else transactions, historical reads at a revision, and compaction as one linearizable history. It is not partitioned by key, because one transaction can touch several keys.

`TestJepsenMVCCTxnFaults` runs that model against a real 5-process cluster with the same nemesis. The local run recorded **621 ops** (618 completed, 3 unknown): 271 transactions, 187 latest read transactions, 118 historical read transactions, and 45 compactions, with **2 faults** (1 SIGKILL, 1 partition). Porcupine returned `Ok` in 9.7ms. The history is kept smaller than the other Jepsen scenarios because the MVCC model is not partitioned by key.

`TestMVCCCheckerCatchesHalfAppliedTxn` applies only the first write of a two-key branch on a local store, then records that operation as an atomic transaction. A concurrent snapshot sees one key written and the other missing. The checker returned `Illegal`, so it rejects a torn transaction.
