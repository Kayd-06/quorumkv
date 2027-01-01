# quorumkv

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

- **`kv/` — Deterministic KV state machine & exactly-once sessions**
  - Operations: `Put`, `Get`, `Delete`, `CompareAndSwap` (CAS), and lexicographical range/prefix `Scan`.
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

### HTTP/JSON Gateway

- `PUT /v1/kv/{key}` — body `{"value":"...","client_id":0,"seq_num":0}`
- `GET /v1/kv/{key}[?stale=true]`
- `DELETE /v1/kv/{key}[?client_id=0&seq_num=0]`
- `POST /v1/cas/{key}` — body `{"expected":"...","expected_exists":true,"new_value":"...","client_id":0,"seq_num":0}`
- `GET /v1/scan?prefix=...&start=...&end=...&limit=...&stale=false`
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

# 3-node cluster benchmarks (run without -race for accurate numbers)
go test -v -run TestClusterBenchmarks ./server/...
```

## Roadmap

- **PR #1 (merged)**: Core Raft engine (`raft/`) and deterministic fault-injecting simulation harness (`sim/`).
- **PR #2 (merged)**: Segmented CRC32C write-ahead log (`wal/`), atomic snapshots, `InstallSnapshot` RPC, log compaction, WAL fuzzing, and extended simulator.
- **PR #3 (merged)**: Key-value state machine, exactly-once client sessions, `ReadIndex` + leader-lease + stale reads, gRPC/HTTP API, Go client, `quorumkv`/`qkvctl` binaries, Docker Compose, multi-process integration tests, and benchmarks.
- **PR #4 (current)**: Live single-server membership changes (Raft §4.1), learners & auto-promotion, graceful removal, `TimeoutNow` leadership transfer, `--join`, `qkvctl member`/`leader` CLI, 1,200-seed membership simulation, and multi-process 3->5->4->3 integration tests.
- **PR #5**: Linearizability verification with Porcupine under real multi-process fault injection (Jepsen-style) plus benchmarks.
- **PR #6**: Interactive cluster visualizer dashboard, documentation site, and signed release.

## License

Apache-2.0. See [LICENSE](LICENSE).
