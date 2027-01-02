# quorumkv

Documentation: https://kayd-06.github.io/quorumkv/

A distributed key-value store built on a from-scratch Go implementation of the Raft consensus protocol (Ongaro & Ousterhout, 2014), backed by a segmented CRC32C write-ahead log, atomic snapshots, gRPC + HTTP/JSON APIs, and a deterministic fault-injecting simulator.

No third-party consensus libraries (such as `etcd/raft` or `hashicorp/raft`) are used for the Raft core.

## Architecture

- **`raft/` — Deterministic Raft state machine**
  - `RawNode` exposes a single-threaded `Tick()` / `Step(msg)` / `Propose(data)` / `ReadIndex(reqID)` / `Ready()` / `Advance(rd)` API with zero goroutines and zero wall-clock reads, allowing exact deterministic replay.
  - PreVote extension (Raft dissertation section 9.6), AppendEntries fast conflict backoff (section 5.3), current-term commit rule (section 5.4.2 / Figure 8), leader no-op on election (section 8), `InstallSnapshot` RPC, and heartbeat-quorum `ReadIndex` (section 6.4).

- **`wal/` — Segmented WAL & atomic snapshots (`raft.Storage`)**
  - Big-endian `[4B length][4B CRC32C][payload]` records for `HardState`, log `Entry`, and `Compact` anchors.
  - Segment rotation, group-commit `fsync` batching (`Sync: true`, `GroupCommit: true` by default), torn-tail truncation on restart, and `ErrCorrupted` on CRC32C mismatch or mid-log corruption.
  - Atomic snapshots (`temp -> fsync -> rename -> dir fsync`) with safe deletion of obsolete WAL segments.

- **`kv/` — Deterministic MVCC KV state machine & exactly-once sessions**
  - Operations: `Put`, `Get`, `Delete`, `CompareAndSwap` (CAS), lexicographical range/prefix `Scan`, historical reads (`GetAt`, `ScanAt`), and deterministic MVCC compaction (`Compact` / `OpCompact`).
  - **MVCC revisioned keyspace & atomic transactions**: monotonic global revision counter with per-key version histories (`CreateRev`, `ModRev`, `Version`, tombstones), flat etcd-style `Txn(Compare[], Then[], Else[])` (`OpTxn`) with single-revision atomicity, snapshot-isolated read-only transactions (`ReadTxn`, `BeginRead`), and versioned `QKV3` snapshots (backward-compatible with `QKV2` and `QKV1`).
  - **Exactly-once writes**: every mutating RPC carries `(client_id, seq_num)`. The state machine maintains a per-client deduplication table (`lastSeq` + cached `Result`) replicated through the Raft log and persisted inside KV snapshots, so retried writes after a network timeout or leader failover apply at most once.
  - **Out-of-order / duplicate sequence handling**: `seq_num == lastSeq` returns the cached result without re-applying; `seq_num < lastSeq` returns `ErrStaleSeq`.
  - **Key TTL / leases**: intentionally omitted in PR #3 to avoid wall-clock determinism hazards and scope bloat; may be added via replicated logical deadlines in a future PR.

- **`proto/`, `server/`, `client/`, `cmd/` — Networking, server, CLI, and Go client**
  - Node-to-node `RaftTransport` over gRPC (batched Raft RPCs including `InstallSnapshot`).
  - Client `KV` gRPC API plus an HTTP/JSON gateway (`/v1/kv/{key}`, `/v1/cas/{key}`, `/v1/scan`, `/v1/status`), health probes (`/healthz`, `/readyz`), and Prometheus metrics (`/metrics`).
  - Followers return a `LeaderHint` on gRPC (or transparently forward HTTP gateway requests to the leader).
  - Go client (`client/`) handles leader discovery and caching, exponential backoff retries on leader changes, automatic `(clientID, seqNum)` session tracking across retries, and `context.Context` timeouts.

- **`sim/` — Deterministic network and fault simulator**
  - Seeded `*rand.Rand` event loop injecting drops, delays, duplicates, symmetric/asymmetric partitions, crashes/restarts (`SimulatedDisk` and real `wal.Store`), compaction + `InstallSnapshot`, and KV client retry/linearizable-read checks.

## Consistency Model

- **Writes (`Put`, `Delete`, `CompareAndSwap`)**:
  - Linearizable and durable on a majority quorum (`fsync` enabled by default).
  - Exactly-once per `(client_id, seq_num)` across client retries and leader failovers.
- **Reads (`Get`, `Scan`)**:
  - **Default — Linearizable via `ReadIndex`**: the leader records `commitIndex` as `readIndex` (after committing an entry in its current term), confirms leadership with a heartbeat quorum round-trip, waits until `lastApplied >= readIndex`, and serves from its state machine. No clock assumptions.
  - **Optional — Leader Lease (`--lease-read`)**: skips the heartbeat round-trip when the leader received heartbeat acknowledgements from a quorum within `(ElectionTick / 2) * TickInterval`. **Clock-drift assumption**: requires monotonic clock skew between nodes to stay strictly smaller than `(ElectionTick / 2) * TickInterval` (e.g., `< 150 ms` at default 30 ms tick / 10 election ticks), and no process pauses (GC/VM/SIGSTOP) exceeding the lease window. Disabled by default.
  - **Opt-in — Stale / Serializable (`stale=true` / `--stale`)**: served locally by any node (leader or follower) directly from its current applied state machine without contacting the leader. Fast and partition-tolerant, but may return stale values.

## Quickstart (3-Node Local Cluster)

### Option A: Docker Compose

```bash
docker compose up --build -d
```

Nodes expose HTTP gateways on `localhost:8081`, `localhost:8082`, `localhost:8083` and gRPC on `localhost:9081`, `localhost:9082`, `localhost:9083`.

### Option B: Local Binaries

```bash
go build -o bin/quorumkv ./cmd/quorumkv
go build -o bin/qkvctl ./cmd/qkvctl

PEERS="1=127.0.0.1:9081,2=127.0.0.1:9082,3=127.0.0.1:9083"
./bin/quorumkv --id 1 --peers "$PEERS" --grpc-addr 127.0.0.1:9081 --http-addr 127.0.0.1:8081 --data-dir /tmp/qkv1 &
./bin/quorumkv --id 2 --peers "$PEERS" --grpc-addr 127.0.0.1:9082 --http-addr 127.0.0.1:8082 --data-dir /tmp/qkv2 &
./bin/quorumkv --id 3 --peers "$PEERS" --grpc-addr 127.0.0.1:9083 --http-addr 127.0.0.1:8083 --data-dir /tmp/qkv3 &
```

### Using `qkvctl`

```bash
ENDPOINTS="127.0.0.1:9081,127.0.0.1:9082,127.0.0.1:9083"

./bin/qkvctl --endpoints "$ENDPOINTS" status
./bin/qkvctl --endpoints "$ENDPOINTS" put greeting "hello world"
./bin/qkvctl --endpoints "$ENDPOINTS" get greeting
./bin/qkvctl --endpoints "$ENDPOINTS" get --stale greeting
./bin/qkvctl --endpoints "$ENDPOINTS" cas greeting "hello world" "hello raft"
./bin/qkvctl --endpoints "$ENDPOINTS" scan --prefix greet --limit 10
./bin/qkvctl --endpoints "$ENDPOINTS" del greeting
./bin/qkvctl --endpoints "$ENDPOINTS" get --rev 2 greeting
./bin/qkvctl --endpoints "$ENDPOINTS" scan --prefix greet --rev 2
./bin/qkvctl --endpoints "$ENDPOINTS" compact 4

# Transaction syntax is read from stdin.
./bin/qkvctl --endpoints "$ENDPOINTS" txn <<'EOF'
compares:
value("acct:a") = "100"

success requests:
put acct:a 70
put acct:b 80

failure requests:
get acct:a
EOF
```

### Using `curl` (HTTP/JSON Gateway)

```bash
# Put (can hit any node; followers forward to the leader)
curl -X PUT http://127.0.0.1:8081/v1/kv/greeting \
  -H 'Content-Type: application/json' \
  -d '{"value":"hello world"}'

# Linearizable Get (add ?stale=true for local stale read)
curl http://127.0.0.1:8081/v1/kv/greeting
curl "http://127.0.0.1:8082/v1/kv/greeting?stale=true"

# Compare-and-Swap
curl -X POST http://127.0.0.1:8081/v1/cas/greeting \
  -H 'Content-Type: application/json' \
  -d '{"expected":"hello world","new_value":"hello raft"}'

# Range / Prefix Scan
curl "http://127.0.0.1:8081/v1/scan?prefix=greet&limit=10"

# Delete
curl -X DELETE http://127.0.0.1:8081/v1/kv/greeting

# Cluster status, health, readiness, and Prometheus metrics
curl http://127.0.0.1:8081/v1/status
curl http://127.0.0.1:8081/healthz
curl http://127.0.0.1:8081/readyz
curl http://127.0.0.1:8081/metrics
```

## Live Cluster Membership Changes

`quorumkv` implements **single-server membership changes** (Raft dissertation §4.1) rather than joint consensus (§4.3):

- **Why single-server changes?** Adding or removing at most one voter at a time guarantees mathematically that any majority of $C_{\text{old}}$ and any majority of $C_{\text{new}}$ overlap by at least one server, while keeping a single active configuration (`Voters`, `Learners`) instead of dual-quorum `C_old,new` state.
- **Safety rules enforced**:
  - **One pending change at a time**: a second `ConfChange` is rejected (`ErrConfChangePending`) while `pendingConfIndex > commitIndex`.
  - **Current-term commit prerequisite (dissertation §4.1 bug fix)**: a leader must commit at least one entry in its current term before proposing any configuration change (`ErrNotCommittedInTerm`).
  - **Effect on append**: `EntryConfChange` takes effect immediately when appended (not when committed), with deterministic rollback on log truncation and full `ConfState` (`Voters`, `Learners`, `Addresses`) persisted in both `EntryConfChange` entries and WAL v2 snapshots (`QSN2`).
- **Learners**: new nodes join as non-voting learners that receive log entries and snapshots without voting or counting toward quorums. `member add` adds as learner, waits until lag `<= --catchup-threshold` (default 10 entries), and auto-promotes to voter; `member add --learner` + `member promote` splits those steps explicitly.
- **Removal & non-disruption**: removing the current leader commits the exclusion on the new voter set, broadcasts `LeaderCommit`, and steps down cleanly; removed nodes exit cleanly on their own. Active voters ignore `PreVote`/`RequestVote` from non-voters (dissertation §4.2.3) so removed nodes cannot disrupt the cluster.
- **Leadership transfer (`MsgTimeoutNow`, §3.10)**: `leader transfer` hands off leadership in 1 RTT without waiting for an election timeout, cutting leader-removal write unavailability from ~430 ms to ~8 ms.

### Growing & Shrinking a Running Cluster

```bash
# 1. Start node 4 in join mode pointing at any existing cluster member
./bin/quorumkv --id 4 --join 127.0.0.1:9081 \
  --grpc-addr 127.0.0.1:9084 --http-addr 127.0.0.1:8084 --data-dir /tmp/qkv4 &

# 2. Add node 4 as a learner, verify, then promote (or omit --learner to auto-promote after catch-up)
./bin/qkvctl --endpoints "$ENDPOINTS" member add --learner 4 127.0.0.1:9084
./bin/qkvctl --endpoints "$ENDPOINTS" member list
./bin/qkvctl --endpoints "$ENDPOINTS" member promote 4

# 3. Graceful leader removal: transfer leadership first, then remove old leader
./bin/qkvctl --endpoints "$ENDPOINTS" leader transfer
./bin/qkvctl --endpoints "$ENDPOINTS" member remove 1

# Equivalent HTTP/JSON endpoints (any node forwards to the leader):
curl http://127.0.0.1:8081/v1/members
curl -X POST http://127.0.0.1:8081/v1/members -H 'Content-Type: application/json' \
  -d '{"id":4,"addr":"127.0.0.1:9084","learner":false}'
curl -X POST http://127.0.0.1:8081/v1/members/4/promote
curl -X POST http://127.0.0.1:8081/v1/leader/transfer -H 'Content-Type: application/json' -d '{}'
curl -X DELETE http://127.0.0.1:8081/v1/members/1
```

## API Reference

### gRPC (`proto/quorumkv.proto`)

- `KV.Put(PutRequest{key, value, client_id, seq_num}) -> PutResponse{raft_index, raft_term, leader}`
- `KV.Get(GetRequest{key, stale}) -> GetResponse{found, value, raft_index, raft_term, leader}`
- `KV.Delete(DeleteRequest{key, client_id, seq_num}) -> DeleteResponse{existed, raft_index, raft_term, leader}`
- `KV.CompareAndSwap(CASRequest{key, expected_exists, expected_value, new_value, client_id, seq_num}) -> CASResponse{swapped, current_exists, current_value, raft_index, raft_term, leader}`
- `KV.Scan(ScanRequest{prefix, start_key, end_key, limit, stale}) -> ScanResponse{entries, raft_index, raft_term, leader}`
- `KV.Status(StatusRequest{}) -> StatusResponse{node_id, role, term, leader_id, leader_addr, commit_index, last_applied, snapshot_index, peers, learners}`
- `KV.AddMember(AddMemberRequest{node_id, addr, learner}) -> AddMemberResponse{not_leader, leader_hint}`
- `KV.PromoteMember(PromoteMemberRequest{node_id}) -> PromoteMemberResponse{not_leader, leader_hint}`
- `KV.RemoveMember(RemoveMemberRequest{node_id}) -> RemoveMemberResponse{not_leader, leader_hint}`
- `KV.ListMembers(ListMembersRequest{}) -> ListMembersResponse{members, leader_id, term}`
- `KV.TransferLeader(TransferLeaderRequest{target_id}) -> TransferLeaderResponse{not_leader, leader_hint}`
- `KV.Txn(TxnRequest{compare, then_ops, else_ops, client_id, seq_num}) -> TxnResponse{succeeded, revision, responses, duplicate}`
- `KV.ReadTxn(ReadTxnRequest{revision, ops, stale}) -> ReadTxnResponse{revision, responses}`
- `KV.Compact(CompactRequest{revision, client_id, seq_num}) -> CompactResponse{compacted, compacted_revision, revision, duplicate}`

`Get` and `Scan` accept `revision` (0 = latest) and return MVCC metadata.
`Put`, `Delete`, and `CompareAndSwap` responses include the assigned `revision`.
A compacted or future revision returns gRPC `OutOfRange`.

### HTTP/JSON Gateway

- `PUT /v1/kv/{key}` — body `{"value":"...","client_id":0,"seq_num":0}`
- `GET /v1/kv/{key}[?stale=true]`
- `DELETE /v1/kv/{key}[?client_id=0&seq_num=0]`
- `POST /v1/cas/{key}` — body `{"expected":"...","expected_exists":true,"new_value":"...","client_id":0,"seq_num":0}`
- `GET /v1/scan?prefix=...&start=...&end=...&limit=...&stale=false&rev=N`
- `GET /v1/kv/{key}?rev=N`
- `POST /v1/txn`, `POST /v1/readtxn`, `POST /v1/compact`
- `GET /v1/members`, `POST /v1/members`, `POST /v1/members/{id}/promote`, `DELETE /v1/members/{id}`, `POST /v1/leader/transfer`
- `GET /v1/status`, `GET /healthz`, `GET /readyz`, `GET /metrics`

## Measured Numbers

Measured in a Linux 6.12 x86_64 container (8 vCPUs, Intel Xeon, 15 GiB RAM, ext4 on virtualized `/dev/vdc`, `go1.27.3` — container environment, not bare-metal NVMe):

### 3-Node Localhost Cluster (gRPC, `fsync=true`, no `-race`)

| Workload | Concurrency | Ops | Throughput | p50 Latency | p99 Latency |
| --- | ---: | ---: | ---: | ---: | ---: |
| `PUT` (fsync=true) | 1 | 100 | 1,144 ops/sec | 0.79 ms | 1.69 ms |
| `PUT` (fsync=true) | 8 | 800 | 1,363 ops/sec | 5.62 ms | 22.00 ms |
| `PUT` (fsync=true) | 32 | 3,200 | 2,482 ops/sec | 12.40 ms | 33.93 ms |
| `GET` (ReadIndex) | 8 | 1,600 | 19,168 ops/sec | 0.32 ms | 2.00 ms |
| `GET` (LeaderLease) | 8 | 1,600 | 51,818 ops/sec | 0.11 ms | 0.87 ms |

- **Leader Failover Time** (3-node localhost, `fsync=true`, `tick=30ms`, `election=10 ticks`, 5 trials — `SIGKILL`/stop leader until first successful client `PUT`):
  - `min = 423 ms`, `p50 = 433 ms`, `max = 926 ms`.
- **Live Membership Changes (3-node localhost, `fsync=true`, `tick=30ms`, `election=10 ticks`)**:
  - **Learner catch-up for 8 MiB via `InstallSnapshot` + promotion**: `329 ms` on the latest run (earlier runs on this box ranged `132–333 ms`).
  - **Leader removal write-unavailability window (3 trials, without transfer)**: `min = 431 ms`, `p50 = 932 ms`, `max = 934 ms` (about one to two election timeouts; an earlier run measured p50 `431 ms`).
  - **Leader removal write-unavailability window (3 trials, with `TimeoutNow` transfer)**: `min = 27 ms`, `p50 = 27 ms`, `max = 28 ms` (earlier runs measured p50 `8–27 ms`), roughly 30x lower median unavailability than waiting for an election.
- **Membership deterministic simulation sweep**: 1,200 seeds (random `AddLearner`, `Promote`, `RemoveNode` including leader removal, `TransferLeader`, partitions, crashes, compaction), **1,893,648 Raft steps checked**, **2,495 conf changes**, **1,693 leader transfers**, **11,511 compactions**, **2,469 snapshots installed**, **0 invariant violations** (including Config Safety / no disjoint majorities).

### Core Raft, WAL & Simulation (PR #1–#2 baselines)

- **Deterministic simulation sweep**: 1,200 seeds (3-node and 5-node clusters, `PreVote=true/false`, compaction every 8 entries, unsynced-write crashes, partitions, drops/dupes/delays), **2,216,260 Raft steps checked**, **0 invariant violations**, plus 20 KV simulator seeds verifying exactly-once CAS and non-stale `ReadIndex` reads.
- **WAL decoder fuzzing**: `FuzzDecodeRecord` ran **344,348 executions** in 10s with 0 crashes.
- **WAL benchmarks** (128B entry + HardState): `BenchmarkWALAppendFsync` **111.4 µs/op**, `BenchmarkWALAppendNoSync` **1.35 µs/op**, `BenchmarkWALRecovery10k` **3.35 ms/op**, `BenchmarkSnapshotInstall` (64 KiB) **616.1 µs/op**.

## Running Tests

```bash
# Build, lint, and protobuf codegen drift check
go build ./...
go vet ./...
staticcheck ./...
./scripts/gen-proto.sh && git diff --exit-code proto/

# Unit tests with race detector
go test -race -v ./raft/... ./wal/... ./kv/... ./client/...

# Real 3-process integration tests with race detector
go test -race -short -v ./server/...

# Deterministic simulation (1,200 Raft seeds + 20 KV seeds)
go test -race -v -timeout 10m ./sim/...

# Multi-process Jepsen linearizability suite (Porcupine)
go test -v -timeout 10m ./jepsen/...

# Reproducible 3- and 5-node benchmarks (fsync=true)
go run ./bench -csv bench/results.csv
```

## Verification

`quorumkv` is verified at three independent levels: **formal TLA+ model checking** ([`spec/quorumkv.tla`](spec/README.md) with TLC, verifying ElectionSafety, LogMatching, LeaderCompleteness, StateMachineSafety, CommittedEntriesNeverLost, OneConfChangeInFlight, and MembershipConsistent plus reproducing the seed-1097 bug), deterministic in-memory simulation (`sim/`, 2,400+ seeds), and **real multi-process Jepsen-style linearizability verification** (`jepsen/`) checked with [Porcupine](https://github.com/anishathalye/porcupine).

### What is checked (`jepsen/`)

- **Real N=5 OS processes**: Every chaos test compiles `./cmd/quorumkv` and launches 5 independent OS processes on localhost, each with its own WAL/snapshot data directory (`--sync=true`).
- **Zero-root per-link TCP proxy mesh (`jepsen/proxy.go`)**: Each node binds its gRPC listener and outbound transport dialer to a dedicated loopback IP (`127.0.0.101..106`), routing inter-node RPCs through `ProxyMesh` so the nemesis can drop, delay, and partition arbitrary directed links without root or `iptables`.
- **Porcupine models (`jepsen/model.go`)**:
  - `KVModel`: covers `Put`, `Get`, `Delete`, and `CAS`, partitioned by key.
  - `RegisterModel`: single-key linearizable register stress model.
  - **Indeterminate operations**: every invoked operation records exact call/return timestamps; timed-out or unknown-outcome operations are never dropped — they are kept in the history as pending-forever (`Return = maxReturn + 1`) so Porcupine considers both applied and unapplied outcomes soundly.
- **Faults injected on a schedule**:
  - `SIGKILL` + restart (targeting the leader or random peers)
  - `SIGSTOP` / `SIGCONT` process pauses
  - Majority/minority network partitions (`[1,2,3] | [4,5]`)
  - Bridge / asymmetric partitions (`[1,2] - [3] - [4,5]`)
  - Leader isolation
  - Live cluster membership changes (joining node 6 as learner, promoting to voter, then removing node 6)
- **Additional safety assertions**: zero lost acknowledged writes across leader kill + restart, and exactly-once application of concurrent CAS increments.

### Verification results (representative local run)

| Suite | Model | Consistency | Ops Checked (Unknown) | Faults Injected | Porcupine Result |
|---|---|---|---:|---:|---|
| `TestJepsenKVReadIndexFaults` | `KVModel` (3 keys) | ReadIndex | 6,317 (17) | 7 (2 SIGKILL, 1 SIGSTOP, 3 partitions, 1 membership) | `Ok` (12.4 ms) |
| `TestJepsenRegisterSingleKeyStress` | `RegisterModel` (1 key) | ReadIndex | 3,695 (5) | 3 (SIGKILL, partition, SIGSTOP) | `Ok` (9.8 ms) |
| `TestJepsenLeaseReadUnderSIGSTOP` | `KVModel` (2 keys) | LeaderLease | 3,017 (0) | 5 leader `SIGSTOP`/`SIGCONT` pauses | `Ok` (4.6 ms)* |
| `TestJepsenLeaseReadClockSkew` | `KVModel` (1 key) | LeaderLease | 3 (0) | Leader isolation + injected frozen lease clock | `Illegal` (expected)** |
| `TestJepsenStaleModeExcluded` | — | Stale (`WithStale`) | — | — | Explicitly excluded from linearizability |

\* On Linux, Go's `time.Now()` reads `CLOCK_MONOTONIC`, which continues advancing while a process is frozen by `SIGSTOP`. Consequently, a pause longer than the lease window expires the lease before `SIGCONT` returns — leaving only the narrow race window between `hasValidLease()` and socket write.  
\*\* When the leader-lease clock assumption (`drift < election_timeout / 2`) is violated via honest clock injection (`server.Config.Clock`), an isolated old leader serves a stale value (`"v1"` after `"v2"` committed on the new majority leader). Porcupine catches the exact linearizability violation (`Illegal`) and writes the counterexample HTML visualization. Use default **ReadIndex** whenever strict linearizability is required without bounded-clock guarantees.

MVCC verification adds `TestKVSimRandomizedTxnAndCompaction` (40 seeds, 640 steps, 157 compactions, 0 violations) and `TestJepsenMVCCTxnFaults` (4,700 ops, 5 faults, Porcupine `Ok`). `TestMVCCCheckerCatchesHalfAppliedTxn` confirms the checker rejects a half-applied transaction (`Illegal`).

MVCC cluster benchmarks are in [docs/src/benchmarks.md](docs/src/benchmarks.md), produced by `go run ./bench -mvcc -csv bench/results_mvcc.csv`.

### Benchmarks (3-Node and 5-Node, `fsync=true`)

Measured via `go run ./bench -csv bench/results.csv` on `linux/amd64` (8 CPUs, `go1.27.3`, local TCP loopback, `fsync=true`). PR #5 added leader proposal and ReadIndex batching (`raft.RawNode.ProposeBatch` + draining up to 64 queued requests per `processReady()` / WAL `fsync`):

| Cluster | Workload | Concurrency | Before (ops/s) | Before p50 / p99 | After (ops/s) | After p50 / p99 | Speedup |
|---|---|---:|---:|---|---:|---|---:|
| 3-node | PUT | 1 | 823 | 1.08 ms / 2.78 ms | 1,111 | 0.82 ms / 1.71 ms | 1.35x |
| 3-node | PUT | 8 | 1,755 | 4.43 ms / 8.44 ms | 3,910 | 1.84 ms / 3.78 ms | 2.23x |
| 3-node | PUT | 32 | 2,505 | 11.67 ms / 25.87 ms | 9,215 | 3.20 ms / 7.96 ms | 3.68x |
| 3-node | PUT | 64 | 2,656 | 23.33 ms / 37.27 ms | 4,780 | 15.28 ms / 19.31 ms | 1.80x |
| 3-node | GET (ReadIndex) | 32 | 16,584 | 1.56 ms / 5.29 ms | 25,977 | 0.97 ms / 2.65 ms | 1.57x |
| 3-node | GET (LeaderLease) | 32 | 50,631 | 0.48 ms / 1.87 ms | 53,795 | 0.45 ms / 1.69 ms | 1.06x |
| 5-node | PUT | 1 | 1,006 | 0.83 ms / 2.25 ms | 1,043 | 0.86 ms / 1.98 ms | 1.04x |
| 5-node | PUT | 8 | 811 | 9.64 ms / 18.01 ms | 3,032 | 2.64 ms / 4.70 ms | 3.74x |
| 5-node | PUT | 32 | 1,113 | 28.06 ms / 55.74 ms | 7,308 | 4.29 ms / 7.78 ms | 6.57x |
| 5-node | PUT | 64 | 1,236 | 51.39 ms / 71.04 ms | 10,596 | 5.94 ms / 10.45 ms | 8.57x |
| 5-node | GET (ReadIndex) | 32 | 20,514 | 1.24 ms / 4.44 ms | 23,406 | 1.11 ms / 2.95 ms | 1.14x |
| 5-node | GET (LeaderLease) | 32 | 57,417 | 0.46 ms / 1.85 ms | 60,395 | 0.43 ms / 1.72 ms | 1.05x |

Full tables and raw CSVs are checked in under `bench/results.md`, `bench/results.csv`, and `bench/results_before_batching.csv`.

## Roadmap

- **PR #1 (merged)**: Core Raft engine (`raft/`) and deterministic fault-injecting simulation harness (`sim/`).
- **PR #2 (merged)**: Segmented CRC32C write-ahead log (`wal/`), atomic snapshots, `InstallSnapshot` RPC, log compaction, WAL fuzzing, and extended simulator.
- **PR #3 (merged)**: Key-value state machine, exactly-once client sessions, `ReadIndex` + leader-lease + stale reads, gRPC/HTTP API, Go client, `quorumkv`/`qkvctl` binaries, Docker Compose, multi-process integration tests, and benchmarks.
- **PR #4 (merged)**: Live single-server membership changes (Raft §4.1), learners & auto-promotion, graceful removal, `TimeoutNow` leadership transfer, `--join`, `qkvctl member`/`leader` CLI, 1,200-seed membership simulation, and multi-process 3->5->4->3 integration tests.
- **PR #5 (merged)**: Linearizability verification with Porcupine under real multi-process fault injection (Jepsen-style), leader proposal/ReadIndex batching, and 3-/5-node benchmarks.
- **PR #6 (current)**: Embedded 3D cluster visualizer (`--ui-addr`, `cmd/qkvdemo`), mdBook documentation site on GitHub Pages, v0.1.0 signed release pipeline (GoReleaser + GHCR + SBOM + Cosign + provenance), and repository governance.

## License

Apache-2.0. See [LICENSE](LICENSE).
