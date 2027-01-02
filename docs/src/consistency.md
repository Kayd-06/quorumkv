# Consistency Model

quorumkv provides three explicit read consistency modes so operators can choose the exact latency/safety tradeoff required.

## 1. Linearizable Reads — `ReadIndex` (Default)

- Every `Get` and `Scan` by default uses Raft **ReadIndex** (Ongaro §6.4):
  1. The leader records its current `commitIndex` as `readIndex`.
  2. The leader confirms with a quorum via a heartbeat round that it is still leader in the current term (no log entry written, no WAL `fsync`).
  3. Once `appliedIndex >= readIndex`, the leader serves the read from its local KV state machine.
- **Guarantee**: Strictly linearizable under arbitrary crashes, network partitions, and process pauses (`SIGSTOP`/`SIGCONT`), with zero clock assumptions. Verified with Porcupine across 21,000+ real multi-process operations.

## 2. Leader-Lease Reads — `--lease-read` (Opt-In, Clock-Dependent)

- When `--lease-read=true` is enabled, the leader tracks the timestamp of the most recent `AppendEntriesResp` from each voter. If a quorum acknowledged within `leaseWindow = (ElectionTick / 2) * TickInterval`, the leader serves reads locally without a heartbeat RTT (~2x higher read throughput).
- **Important Caveat (Verified in `TestJepsenLeaseReadClockSkew`)**:
  - Leader-lease reads **require bounded clock/scheduling drift** strictly less than `election_timeout / 2`.
  - Under Linux `SIGSTOP`/`SIGCONT`, Go's `time.Now()` reads `CLOCK_MONOTONIC`, which continues advancing while the process is frozen — so pauses longer than `leaseWindow` expire the lease before `SIGCONT` returns (leaving only the narrow window between `hasValidLease()` and writing the RPC response).
  - However, when clock skew violates the bound (demonstrated honestly via `server.Config.Clock` in `TestJepsenLeaseReadClockSkew`), an isolated old leader serves a stale value (`"v1"` after `"v2"` committed on the new majority leader), and Porcupine detects the exact `Illegal` linearizability violation.
  - **Recommendation**: Keep default **ReadIndex** whenever strict linearizability is required without hardware-synchronized clocks.

## 3. Stale / Serializable Reads — `WithStale()`

- Opt-in follower reads served directly from any node's local applied state machine.
- Explicitly excluded from linearizable verification guarantees (`TestJepsenStaleModeExcluded`).

## Write Semantics

- All mutations (`Put`, `Delete`, `CompareAndSwap`) go through Raft consensus with WAL `fsync=true` by default and advance the global MVCC revision by 1 when they modify state (no-op deletes and failed CAS do not advance the revision).
- Historical reads (`GetAt`, `ScanAt`) and snapshot-isolated read-only transactions (`ReadTxn`, `BeginRead`) observe an immutable snapshot of the keyspace at any revision in `[CompactedRevision(), Revision()]`, returning `ErrCompacted` below the compaction floor and `ErrFutureRevision` above the current revision.
- Multi-key conditional transactions (`OpTxn`: flat `Compare[]` / `Then[]` / `Else[]`, intentionally non-nested for bounded single-pass execution) replicate as a single Raft entry and apply atomically under at most one global revision increment.
- Client sessions (`ClientID`, `SeqNum`) guarantee **exactly-once** application across leader crashes and client retries.
