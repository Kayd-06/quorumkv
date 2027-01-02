# TLA+ Formal Specification

`spec/quorumkv.tla` is a formal TLA+ specification of quorumkv's Raft protocol implementation (`raft/raft.go` and `server/server.go`), checked exhaustively with the TLC model checker (`tla2tools.jar` v1.8.0). It is written to match the Go code rather than textbook Raft, including PreVote, single-server membership changes with learners, local compaction and `InstallSnapshot`, `TimeoutNow` leadership transfer, and crash/restart recovery.

## Safety Invariants Checked

| Invariant | Meaning |
| --- | --- |
| `ElectionSafety` | At most one leader is ever elected in any given term (`leadersOfTerm`). |
| `LogMatching` | If two logs contain an entry with the same index and term, their entries match at every index back to the later snapshot boundary. |
| `LeaderCompleteness` | Any leader in term `t` contains every entry committed in a term `< t` (either in its log or covered by its snapshot). |
| `StateMachineSafety` | No two nodes ever have different entries at the same committed index. |
| `CommittedEntriesNeverLost` | Every entry at or below any node's `commitIndex` matches the permanently recorded `committed` log. |
| `OneConfChangeInFlight` | At most one uncommitted `ConfChange` entry exists in any node's log at any time. |
| `MembershipConsistent` | Every node's active `(voters, learners)` equals its snapshot-boundary (or initial) configuration replayed with the `ConfChange` entries currently in its log. |

## Action-to-Go Mapping

| TLA+ Action | Go Implementation |
| --- | --- |
| `Timeout` / `BecomePreCandidate` | `raftCore.tick` -> `startCampaign` -> `becomePreCandidate` (`raft/raft.go`) |
| `BecomeCandidate` / `LeadNow` | `raftCore.becomeCandidate`, `raftCore.becomeLeader` (appends leader no-op) |
| `HandlePreVote` / `HandlePreVoteResp` | `raftCore.handlePreVote`, `raftCore.handlePreVoteResp` (includes leader-alive check) |
| `HandleVote` / `HandleVoteResp` | `raftCore.handleRequestVote`, `raftCore.handleRequestVoteResp` (ignores non-voters per §4.2.3) |
| `Propose` | `raftCore.propose` / `proposeBatch` |
| `ProposeConfChange` | `raftCore.proposeConfChange` (takes effect on append; requires current-term commit and no pending change) |
| `AdvanceCommit` | `raftCore.maybeAdvanceCommit` -> `commitTo` -> `checkSelfRemovedOnCommit` |
| `SendAppend` | `raftCore.sendAppend` / `bcastAppend` |
| `HandleAppend` | `raftCore.handleAppendEntries` (compacted-prefix case, log-matching check, truncation + `recomputeConfState`) |
| `HandleAppendResp` | `raftCore.handleAppendEntriesResp` (fast conflict backoff, `TimeoutNow` on transferee catch-up) |
| `Compact` | `server.maybeTakeSnapshot` recording `RawNode.ConfStateAt(idx)` (`server/server.go`, `raft/rawnode.go`) |
| `HandleSnap` / `HandleSnapResp` | `raftCore.handleInstallSnapshot`, `raftCore.handleInstallSnapshotResp` |
| `TransferLeader` / `AbortTransfer` | `raftCore.transferLeader`, election-timeout abort in `raftCore.tick` |
| `HandleTimeoutNow` | `raftCore.handleTimeoutNow` |
| `Restart` | `newRaftCore` recovering `HardState`, snapshot, log, and `recomputeConfState` |
| `Drop` | Network message loss (reordering is inherent in the `msgs` set) |

## What Is Modeled vs Abstracted

**Modeled faithfully:**
- PreVote with nondeterministic receiver-side leader-alive rejection, plus non-voter vote filtering (§4.2.3).
- Leader no-op entry on election, current-term commit rule (§5.4.2), fast conflict backoff (§5.3), and the compacted-prefix `AppendEntries` branch.
- Single-server membership changes (`addLearner`, `promote`, `remove`) taking effect on append, one uncommitted change at a time, current-term commit prerequisite, `everMember` guard for joining nodes, and self-removal step-down.
- Local compaction recording `ConfStateAt(idx)`, `InstallSnapshot` RPCs, `TimeoutNow` leadership transfer, crash/restart from durable state, and message loss/reordering.

**Abstracted away:**
- **Timers**: election and heartbeat ticks are nondeterministic; the PreVote "leader heard from recently" window is a nondeterministic boolean at the receiver.
- **Persistence boundary**: the server persists each `Ready` (`HardState` + log entries) before sending messages, so crashes lose only volatile state; unsynced-write loss is covered by `sim/`.
- **Batching & transport**: `AppendEntries` carries the full suffix from `nextIndex`; messages are delivered at most once from a set and retransmitted explicitly via `SendAppend`.
- **Upper layers**: `ReadIndex`, leader leases, client sessions, and the KV state machine are omitted (verified by `sim/` and `jepsen/`).

## Seed-1097 Bug Reproduction (`bug1097.cfg`)

During PR #4 CI, deterministic simulation seed `1097` caught a real membership-rollback bug (fixed in commit `9831bfc`, regression test `TestMembershipRegressionSeed1097`): after local compaction discarded committed `ConfChange` entries, `recomputeConfState` rebuilt membership from the cached startup `baseConf` instead of reading `snap.Metadata.ConfState` from storage.

Setting `StaleBootstrap = TRUE` in `spec/bug1097.cfg` models this exact pre-`9831bfc` behavior. TLC finds a **21-state counterexample** (depth 22, 12,373 distinct states, ~3 seconds) violating `MembershipConsistent`: a leader commits a membership change removing a peer, compacts its log at index 2 (recording the updated voter set in the snapshot), and restarts, rolling `voters` back to the stale bootstrap set `{s1, s2, s3}`. CI asserts that `bug1097.cfg` fails with TLC exit code `12`, proving the checker catches the regression.

## Configurations & Measured TLC Results

Measured locally with `tla2tools.jar` v1.8.0 (Java 21, 8 workers, `SYMMETRY Sym`):

| Config | Scope | Distinct States | Generated States | Depth | Local Runtime | Expected |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `ci.cfg` | Multi-term (`MaxTerm=2`) PreVote, elections, replication, `ConfChange`, retransmission, drops | 356,529 | 2,345,845 | 44 | 36 s | Pass (exit 0) |
| `ci-snap-transfer.cfg` | Compaction, `InstallSnapshot`, `ConfChange`, `TimeoutNow` transfer, PreVote, drops | 355,426 | 3,330,466 | 39 | 27 s | Pass (exit 0) |
| `ci-crash.cfg` | Multi-term (`MaxTerm=2`) crash/restart (`MaxCrashes=1`), PreVote, replication, drops | 353,155 | 1,740,183 | 47 | 22 s | Pass (exit 0) |
| `bug1097.cfg` | `StaleBootstrap = TRUE` seed-1097 membership rollback reproduction | 12,373 | 39,394 | 22 | 3 s | Fail (exit 12, 21-state trace) |
| `nightly.cfg` | Combined multi-term (`MaxTerm=2, MaxLogLen=3, MaxCrashes=1`) with all features enabled | — | — | — | Nightly workflow | Pass (exit 0) |

## Running Locally

```bash
# Download pinned tla2tools.jar v1.8.0 and verify SHA-256
curl -fsSL https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar -o /tmp/tla2tools.jar
echo "31fe0a81bb10c68f42b1a3fbfb9b3134122e866bfe6191869291b4d41a55191c  /tmp/tla2tools.jar" | sha256sum -c -

# Run the CI safety configs
cd spec
java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -workers auto -cleanup -noGenerateSpecTE -config ci.cfg quorumkv.tla
java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -workers auto -cleanup -noGenerateSpecTE -config ci-snap-transfer.cfg quorumkv.tla
java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -workers auto -cleanup -noGenerateSpecTE -config ci-crash.cfg quorumkv.tla

# Reproduce the seed-1097 bug (expected exit code 12)
java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -workers auto -cleanup -noGenerateSpecTE -config bug1097.cfg quorumkv.tla
```
