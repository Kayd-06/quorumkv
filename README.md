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

## API Reference

### gRPC (`proto/quorumkv.proto`)

- `KV.Put(PutRequest{key, value, client_id, seq_num}) -> PutResponse{raft_index, raft_term, leader}`
- `KV.Get(GetRequest{key, stale}) -> GetResponse{found, value, raft_index, raft_term, leader}`
- `KV.Delete(DeleteRequest{key, client_id, seq_num}) -> DeleteResponse{existed, raft_index, raft_term, leader}`
- `KV.CompareAndSwap(CASRequest{key, expected_exists, expected_value, new_value, client_id, seq_num}) -> CASResponse{swapped, current_exists, current_value, raft_index, raft_term, leader}`
- `KV.Scan(ScanRequest{prefix, start_key, end_key, limit, stale}) -> ScanResponse{entries, raft_index, raft_term, leader}`
- `KV.Status(StatusRequest{}) -> StatusResponse{node_id, role, term, leader_id, leader_addr, commit_index, last_applied, snapshot_index}`

### HTTP/JSON Gateway

- `PUT /v1/kv/{key}` — body `{"value":"...","client_id":0,"seq_num":0}`
- `GET /v1/kv/{key}[?stale=true]`
- `DELETE /v1/kv/{key}[?client_id=0&seq_num=0]`
- `POST /v1/cas/{key}` — body `{"expected":"...","expected_exists":true,"new_value":"...","client_id":0,"seq_num":0}`
- `GET /v1/scan?prefix=...&start=...&end=...&limit=...&stale=false`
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
- **PR #3 (current)**: Key-value state machine, exactly-once client sessions, `ReadIndex` + leader-lease + stale reads, gRPC/HTTP API, Go client, `quorumkv`/`qkvctl` binaries, Docker Compose, multi-process integration tests, and benchmarks.
- **PR #4**: Joint-consensus or single-server membership changes.
- **PR #5**: Linearizability verification with Porcupine under real multi-process fault injection (Jepsen-style) plus benchmarks.
- **PR #6**: Interactive cluster visualizer dashboard, documentation site, and signed release.

## License

Apache-2.0. See [LICENSE](LICENSE).
