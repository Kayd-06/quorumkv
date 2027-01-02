# quorumkv

Documentation: https://kayd-06.github.io/quorumkv/ · Latest release: [v0.2.0](https://github.com/Kayd-06/quorumkv/releases/tag/v0.2.0) · [Changelog](CHANGELOG.md)

A distributed key-value store built on a from-scratch Go implementation of the Raft consensus protocol (Ongaro & Ousterhout, 2014), backed by a segmented CRC32C write-ahead log and atomic snapshots.

- **Linearizable reads and writes**: [ReadIndex](#consistency-model) reads by default, durable majority commits, and exactly-once writes through client sessions.
- **MVCC and transactions**: historical reads at a revision, atomic multi-key conditional transactions (`Txn`), snapshot-isolated read transactions (`ReadTxn`), and replicated compaction.
- **Live membership changes**: add learners, promote them to voters, remove nodes, and transfer leadership without stopping the cluster.
- **Replication pipelining and flow control**: bounded in-flight `AppendEntries` per follower, with backpressure when the leader is overloaded.
- **APIs and tools**: gRPC and HTTP/JSON APIs, a Go client, the `qkvctl` CLI, and an embedded 3D cluster visualizer.
- **Verification**: TLA+ model checking with TLC, a deterministic fault-injecting simulator, and multi-process Jepsen-style tests checked with Porcupine.

No third-party consensus libraries (such as `etcd/raft` or `hashicorp/raft`) are used for the Raft core.

## Architecture

- **`raft/` — Deterministic Raft state machine**
  - `RawNode` exposes a single-threaded `Tick()` / `Step(msg)` / `Propose(data)` / `ProposeBatch(datas)` / `ReadIndex(ctx)` / `Ready()` / `Advance(rd)` API with zero goroutines and zero wall-clock reads, allowing exact deterministic replay.
  - PreVote extension (Raft dissertation section 9.6), AppendEntries fast conflict backoff (section 5.3), current-term commit rule (section 5.4.2 / Figure 8), leader no-op on election (section 8), `InstallSnapshot` RPC, and heartbeat-quorum `ReadIndex` (section 6.4).
  - Per-follower `Progress` states (`StateProbe`, `StateReplicate`, `StateSnapshot`) and pipelined replication within a bounded in-flight window: 256 messages or 8 MiB per follower by default, with at most 64 entries or 1 MiB per `AppendEntries`. Leader proposal batching (`ProposeBatch`) appends up to 64 queued proposals in one step.

- **`wal/` — Segmented WAL & atomic snapshots (`raft.Storage`)**
  - Big-endian `[4B length][4B CRC32C][payload]` records for `HardState`, log `Entry`, and `Compact` anchors.
  - Segment rotation, group-commit `fsync` batching (`Sync: true`, `GroupCommit: true` by default), torn-tail truncation on restart, and `ErrCorrupted` on CRC32C mismatch or mid-log corruption.
  - Atomic snapshots (`temp -> fsync -> rename -> dir fsync`) with safe deletion of obsolete WAL segments.

- **`kv/` — Deterministic MVCC KV state machine & exactly-once sessions**
  - Operations: `Put`, `Get`, `Delete`, `CompareAndSwap` (CAS), lexicographical range/prefix `Scan`, historical reads (`GetAt`, `ScanAt`), and deterministic MVCC compaction (`Compact` / `OpCompact`).
  - **MVCC revisioned keyspace & atomic transactions**: monotonic global revision counter with per-key version histories (`CreateRev`, `ModRev`, `Version`, tombstones), flat etcd-style `Txn(Compare[], Then[], Else[])` (`OpTxn`) with single-revision atomicity, snapshot-isolated read-only transactions (`ReadTxn`, `BeginRead`), and versioned `QKV3` snapshots (backward-compatible with `QKV2` and `QKV1`).
  - **Exactly-once writes**: the Go client and `qkvctl` attach `(client_id, seq_num)` to every mutating RPC; direct gRPC or HTTP callers must supply a non-zero `client_id` to get deduplication. The state machine maintains a per-client deduplication table (`lastSeq` + cached `Result`) replicated through the Raft log and persisted inside KV snapshots, so retried writes after a network timeout or leader failover apply at most once.
  - **Out-of-order / duplicate sequence handling**: `seq_num == lastSeq` returns the cached result without re-applying; `seq_num < lastSeq` returns `ErrStaleSeq`.
  - **Key TTL / leases**: not supported, to keep the state machine independent of wall-clock time.

- **`proto/`, `server/`, `client/`, `cmd/` — Networking, server, CLI, and Go client**
  - Node-to-node `RaftTransport` over gRPC (batched Raft RPCs including `InstallSnapshot`).
  - Client `KV` gRPC API plus an HTTP/JSON gateway (`/v1/kv/{key}`, `/v1/cas/{key}`, `/v1/scan`, `/v1/txn`, `/v1/readtxn`, `/v1/compact`, `/v1/status`), health probes (`/healthz`, `/readyz`), and Prometheus metrics (`/metrics`).
  - Followers return a `LeaderHint` on gRPC (or transparently forward HTTP gateway requests to the leader).
  - Go client (`client/`) handles leader discovery and caching, jittered exponential backoff retries on leader changes and overload, automatic `(clientID, seqNum)` session tracking across retries, and `context.Context` timeouts.

- **`ui/` and `cmd/qkvdemo` — Embedded cluster visualizer**
  - Three.js visualizer bundled with `go:embed`, driven by live Raft state (`/debug/raft-state`) and server-sent events (`/debug/raft-events`).

- **`sim/` — Deterministic network and fault simulator**
  - Seeded `*rand.Rand` event loop injecting drops, delays, duplicates, symmetric/asymmetric partitions, crashes/restarts (`SimulatedDisk` and real `wal.Store`), compaction + `InstallSnapshot`, and KV client retry/linearizable-read checks.

## Consistency Model

- **Writes (`Put`, `Delete`, `CompareAndSwap`, `Txn`, `Compact`)**:
  - Linearizable and durable on a majority quorum (`fsync` enabled by default).
  - Exactly-once per `(client_id, seq_num)` across client retries and leader failovers, when a non-zero `client_id` is supplied.
  - A transaction that writes advances the global MVCC revision once, regardless of how many keys it changes.
- **Reads (`Get`, `Scan`, `ReadTxn`)**:
  - **Default — Linearizable via `ReadIndex`**: the leader records `commitIndex` as `readIndex` (after committing an entry in its current term), confirms leadership with a heartbeat quorum round-trip, waits until `lastApplied >= readIndex`, and serves from its state machine. No clock assumptions.
  - **Optional — Leader Lease (`--lease-read`)**: skips the heartbeat round-trip when the leader received heartbeat acknowledgements from a quorum within `(ElectionTick / 2) * TickInterval`. **Clock-drift assumption**: requires monotonic clock skew between nodes to stay strictly smaller than `(ElectionTick / 2) * TickInterval` (e.g., `< 250 ms` at the `quorumkv` default `--tick-ms 50` and 10 election ticks). If the lease clock freezes or drifts beyond this bound, an old leader can serve stale reads (`TestJepsenLeaseReadClockSkew`). Disabled by default.
  - **Opt-in — Stale / Serializable (`stale=true` / `--stale`)**: served locally by any node (leader or follower) directly from its current applied state machine without contacting the leader. Fast and partition-tolerant, but may return stale values.
- **Historical reads (`--rev N` / `?rev=N` / gRPC `revision`)**: return data as of MVCC revision `N` (0 = latest). The node first confirms leadership in the same way as for a latest read, unless the request is stale. `ReadTxn` evaluates several read-only operations at one revision. MVCC revisions are separate from Raft log indexes.

## Install a Release

The latest release is [v0.2.0](https://github.com/Kayd-06/quorumkv/releases/tag/v0.2.0). Each release provides archives containing `quorumkv` and `qkvctl` for Linux and macOS (`amd64` and `arm64`), an SPDX SBOM per archive, `checksums.txt`, and a multi-arch container image (`linux/amd64` and `linux/arm64`) at `ghcr.io/kayd-06/quorumkv`.

The [release workflow](.github/workflows/release.yml) signs `checksums.txt` and the container image digest with keyless Cosign, and creates GitHub build-provenance attestations for both.

```bash
# Linux amd64; change the archive name for another platform
curl -fsSLO https://github.com/Kayd-06/quorumkv/releases/download/v0.2.0/quorumkv_0.2.0_linux_amd64.tar.gz
curl -fsSLO https://github.com/Kayd-06/quorumkv/releases/download/v0.2.0/checksums.txt
curl -fsSLO https://github.com/Kayd-06/quorumkv/releases/download/v0.2.0/checksums.txt.sig
curl -fsSLO https://github.com/Kayd-06/quorumkv/releases/download/v0.2.0/checksums.txt.pem

IDENTITY="https://github.com/Kayd-06/quorumkv/.github/workflows/release.yml@refs/tags/v0.2.0"

# Verify the signature on the checksum file, then the archive checksum
cosign verify-blob checksums.txt \
  --signature checksums.txt.sig --certificate checksums.txt.pem \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
grep ' quorumkv_0.2.0_linux_amd64.tar.gz$' checksums.txt | sha256sum -c -

# Verify build provenance with the GitHub CLI
gh attestation verify quorumkv_0.2.0_linux_amd64.tar.gz --repo Kayd-06/quorumkv \
  --signer-workflow Kayd-06/quorumkv/.github/workflows/release.yml

tar -xzf quorumkv_0.2.0_linux_amd64.tar.gz
./quorumkv --version
```

On macOS, use `shasum -a 256 -c -` instead of `sha256sum -c -`.

Container image:

```bash
IDENTITY="https://github.com/Kayd-06/quorumkv/.github/workflows/release.yml@refs/tags/v0.2.0"

cosign verify ghcr.io/kayd-06/quorumkv:0.2.0 \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com

docker pull ghcr.io/kayd-06/quorumkv:0.2.0
docker run --rm ghcr.io/kayd-06/quorumkv:0.2.0 --version
```

The image's entrypoint is `quorumkv`; it also contains `/usr/local/bin/qkvctl`. The demo command `cmd/qkvdemo` is built from source.

**Upgrading from v0.1.0:** v0.2.0 writes `QKV3` snapshots and reads `QKV1`, `QKV2`, and `QKV3` snapshots. Back up each node's data directory and upgrade all nodes together. Downgrading to v0.1.0 is not supported after v0.2.0 writes `QKV3` snapshots or transaction and compaction log entries.

## Quickstart (3-Node Local Cluster)

### Option A: Docker Compose

```bash
docker compose up --build -d

ENDPOINTS="127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
HTTP="http://127.0.0.1:8001"
HTTP2="http://127.0.0.1:8002"
```

Nodes expose HTTP gateways on `localhost:8001`, `localhost:8002`, `localhost:8003` and gRPC on `localhost:7001`, `localhost:7002`, `localhost:7003`. Build `qkvctl` with `go build -o bin/qkvctl ./cmd/qkvctl` or use a release binary.

### Option B: Local Binaries

Requires Go 1.27 or later.

```bash
go build -o bin/quorumkv ./cmd/quorumkv
go build -o bin/qkvctl ./cmd/qkvctl

PEERS="1=127.0.0.1:9081,2=127.0.0.1:9082,3=127.0.0.1:9083"
./bin/quorumkv --id 1 --peers "$PEERS" --grpc-addr 127.0.0.1:9081 --http-addr 127.0.0.1:8081 --data-dir /tmp/qkv1 &
./bin/quorumkv --id 2 --peers "$PEERS" --grpc-addr 127.0.0.1:9082 --http-addr 127.0.0.1:8082 --data-dir /tmp/qkv2 &
./bin/quorumkv --id 3 --peers "$PEERS" --grpc-addr 127.0.0.1:9083 --http-addr 127.0.0.1:8083 --data-dir /tmp/qkv3 &

ENDPOINTS="127.0.0.1:9081,127.0.0.1:9082,127.0.0.1:9083"
HTTP="http://127.0.0.1:8081"
HTTP2="http://127.0.0.1:8082"
```

### Using `qkvctl`

The examples below assume a fresh local-binary cluster (Option B). For Docker Compose, keep the `ENDPOINTS`, `HTTP`, and `HTTP2` values from Option A.

```bash
ENDPOINTS="127.0.0.1:9081,127.0.0.1:9082,127.0.0.1:9083"

./bin/qkvctl --endpoints "$ENDPOINTS" status
./bin/qkvctl --endpoints "$ENDPOINTS" put greeting "hello world"       # revision 1
./bin/qkvctl --endpoints "$ENDPOINTS" get greeting
./bin/qkvctl --endpoints "$ENDPOINTS" get --stale greeting
./bin/qkvctl --endpoints "$ENDPOINTS" cas greeting "hello world" "hello raft"  # revision 2
./bin/qkvctl --endpoints "$ENDPOINTS" scan --prefix greet --limit 10
./bin/qkvctl --endpoints "$ENDPOINTS" put greeting.note "first note"   # revision 3
./bin/qkvctl --endpoints "$ENDPOINTS" del greeting                    # revision 4

# Historical reads
./bin/qkvctl --endpoints "$ENDPOINTS" get --rev 2 greeting
./bin/qkvctl --endpoints "$ENDPOINTS" scan --prefix greet --rev 2

# Compact MVCC history; revision 4 remains readable
./bin/qkvctl --endpoints "$ENDPOINTS" compact 4

./bin/qkvctl --endpoints "$ENDPOINTS" put acct:a 100
./bin/qkvctl --endpoints "$ENDPOINTS" cas acct:b __absent__ 50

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

`--endpoints` and `--timeout` (default `10s`) are global flags and go before the subcommand. `scan` also accepts `--start`, `--end`, and `--stale`. Run `./bin/qkvctl --help` for the full command list, including `member` and `leader`.

A transaction runs its `success requests` if every comparison holds, and its `failure requests` otherwise. Comparisons can test `value`, `version`, `create_revision`, `mod_revision`, and `exists` with `=`, `!=`, `<`, and `>`. Branches can `get`, `range`, `put`, and `delete`. MVCC compaction is separate from Raft log compaction and happens only when requested. See [Transactions and MVCC Revisions](docs/src/transactions.md) for details.

### Using `curl` (HTTP/JSON Gateway)

```bash
HTTP="http://127.0.0.1:8081"
HTTP2="http://127.0.0.1:8082"

# Put (can hit any node; followers forward to the leader)
curl -X PUT "$HTTP/v1/kv/greeting" \
  -H 'Content-Type: application/json' \
  -d '{"value":"hello world"}'

# Linearizable Get, stale read, and historical read
curl "$HTTP/v1/kv/greeting"
curl "$HTTP2/v1/kv/greeting?stale=true"
curl "$HTTP/v1/kv/greeting.note?rev=4"

# Compare-and-Swap
curl -X POST "$HTTP/v1/cas/greeting" \
  -H 'Content-Type: application/json' \
  -d '{"expected_exists":true,"expected_value":"hello world","new_value":"hello raft"}'

# Range / Prefix Scan
curl "$HTTP/v1/scan?prefix=greet&limit=10"
curl "$HTTP/v1/scan?prefix=greet&rev=4"

# Conditional transaction
curl -X POST "$HTTP/v1/txn" \
  -H 'Content-Type: application/json' \
  -d '{
    "compare": [{"key":"acct:a","target":"value","op":"=","value":"70"}],
    "then": [
      {"type":"put","key":"acct:a","value":"60"},
      {"type":"put","key":"acct:b","value":"90"}
    ],
    "else": [{"type":"get","key":"acct:a"}]
  }'

# Read several keys at one revision (0 = latest)
curl -X POST "$HTTP/v1/readtxn" \
  -H 'Content-Type: application/json' \
  -d '{"revision":0,"ops":[{"type":"get","key":"acct:a"},{"type":"get","key":"acct:b"}]}'

# Compact MVCC history
curl -X POST "$HTTP/v1/compact" \
  -H 'Content-Type: application/json' \
  -d '{"revision":4}'

# Delete
curl -X DELETE "$HTTP/v1/kv/greeting"

# Cluster status, health, readiness, and Prometheus metrics
curl "$HTTP/v1/status"
curl "$HTTP/healthz"
curl "$HTTP/readyz"
curl "$HTTP/metrics"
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
- **Leadership transfer (`MsgTimeoutNow`, §3.10)**: `leader transfer` hands off leadership without waiting for an election timeout, reducing the write-unavailability window when the leader is removed (see [Measured Numbers](#measured-numbers)).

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

## Replication Pipelining and Flow Control

| `quorumkv` flag | Default | Effect |
|---|---:|---|
| `--max-inflight-msgs` | 0 (256) | Maximum in-flight pipelined `AppendEntries` messages per follower. `0` uses the Raft default of 256; `1` disables pipelining. |
| `--max-inflight-bytes` | 0 (8 MiB) | Maximum in-flight pipelined `AppendEntries` bytes per follower. `0` uses the Raft default of 8 MiB. |
| `--proposal-queue-size` | 256 | Maximum buffered proposals waiting for the Raft loop. |
| `--max-uncommitted-bytes` | 16777216 (16 MiB) | Maximum payload bytes of uncommitted proposals on the leader. |

When either write limit is reached, new writes (`Put`, `Delete`, `CompareAndSwap`, `Txn`, `Compact`) fail immediately with gRPC `ResourceExhausted` or HTTP `429 Too Many Requests` and the header `Retry-After: 1`. The Go client retries these errors on the leader with jittered exponential backoff, reusing the same `(client_id, seq_num)`. Direct HTTP or gRPC callers should retry with backoff and reuse those identifiers to preserve exactly-once behavior.

If no uncommitted bytes remain, the leader always accepts the first proposal, even if it exceeds `--max-uncommitted-bytes`. Membership changes bypass the uncommitted-byte limit. Monitor `quorumkv_raft_proposals_dropped_total`, `quorumkv_raft_uncommitted_bytes`, and `quorumkv_raft_follower_progress_state` on `/metrics`. See `quorumkv --help` for all server flags and the [Operations Guide](docs/src/ops-guide.md) for tuning.

## Cluster Visualizer

Start a single node with the embedded visualizer:

```bash
./bin/quorumkv --id 1 --grpc-addr 127.0.0.1:7001 --http-addr 127.0.0.1:8001 \
  --ui-addr 127.0.0.1:8090 --data-dir /tmp/qkv-ui
# Open http://127.0.0.1:8090
```

With `--ui-addr`, the visualizer shows that node's terms, commits, stored keys, replicated log (including `TXN` and `COMPACT` entries), and Raft events. Interactive controls are disabled by default. Adding `--demo-faults` enables unauthenticated write, delete, and leadership-transfer controls for that node; do not use it in production.

For an interactive five-node cluster, run the demo from the repository root:

```bash
go run ./cmd/qkvdemo --ui-addr 127.0.0.1:8090
# Add --seed=false to start without initial keys
```

`qkvdemo` builds `quorumkv` and starts five real processes. In its browser view you can partition and heal links, kill and restart nodes, transfer leadership, write and delete keys, and add or remove a sixth node. All UI assets are embedded in the binary and need no CDN; a 2D view is used when WebGL is unavailable.

## API Reference

### gRPC (`proto/quorumkv.proto`)

- `KV.Put(PutRequest{key, value, client_id, seq_num}) -> PutResponse{duplicate, revision}`
- `KV.Get(GetRequest{key, stale, revision}) -> GetResponse{found, value, revision, create_revision, mod_revision, version}`
- `KV.Delete(DeleteRequest{key, client_id, seq_num}) -> DeleteResponse{deleted, duplicate, revision}`
- `KV.CompareAndSwap(CASRequest{key, expected_exists, expected_value, new_value, client_id, seq_num}) -> CASResponse{swapped, current_exists, current_value, duplicate, revision}`
- `KV.Scan(ScanRequest{prefix, start_key, end_key, limit, stale, revision}) -> ScanResponse{items, revision}`
- `KV.Txn(TxnRequest{compare, then_ops, else_ops, client_id, seq_num}) -> TxnResponse{succeeded, revision, responses, duplicate}`
- `KV.ReadTxn(ReadTxnRequest{revision, ops, stale}) -> ReadTxnResponse{revision, responses}`
- `KV.Compact(CompactRequest{revision, client_id, seq_num}) -> CompactResponse{compacted, compacted_revision, revision, duplicate}`
- `KV.Status(StatusRequest{}) -> StatusResponse{node_id, role, term, leader_id, leader_addr, commit_index, last_applied, snapshot_index, last_index, peers, learners}`
- `KV.AddMember(AddMemberRequest{node_id, addr, learner}) -> AddMemberResponse{not_leader, leader_hint}`
- `KV.PromoteMember(PromoteMemberRequest{node_id}) -> PromoteMemberResponse{not_leader, leader_hint}`
- `KV.RemoveMember(RemoveMemberRequest{node_id}) -> RemoveMemberResponse{not_leader, leader_hint}`
- `KV.ListMembers(ListMembersRequest{}) -> ListMembersResponse{members, leader_id, term}`
- `KV.TransferLeader(TransferLeaderRequest{target_id}) -> TransferLeaderResponse{not_leader, leader_hint}`

Key-value responses omitted above for brevity also carry `not_leader` and `leader_hint`, which followers use to point clients at the leader. `Get`, `Scan`, and `ReadTxn` accept `revision` (0 = latest). Scan items are `KeyValue{key, value, create_revision, mod_revision, version}`. Write responses include the assigned MVCC `revision`.

### HTTP/JSON Gateway

- `PUT /v1/kv/{key}` — body `{"value":"...","client_id":0,"seq_num":0}`; a body that is not such a JSON object is stored as raw bytes. Bodies over 4 MiB return `413`.
- `GET /v1/kv/{key}[?stale=true&rev=N]` — returns `found`, `value`, `revision`, `create_revision`, `mod_revision`, and `version`
- `DELETE /v1/kv/{key}`
- `POST /v1/cas/{key}` — body `{"expected_exists":true,"expected_value":"...","new_value":"...","client_id":0,"seq_num":0}`
- `GET /v1/scan?prefix=...&start=...&end=...&limit=...&stale=false&rev=N`
- `POST /v1/txn` — body `{"compare":[...],"then":[...],"else":[...],"client_id":0,"seq_num":0}`
- `POST /v1/readtxn` — body `{"revision":0,"ops":[...],"stale":false}`
- `POST /v1/compact` — body `{"revision":N,"client_id":0,"seq_num":0}`
- `GET /v1/members`, `POST /v1/members`, `POST /v1/members/{id}/promote`, `DELETE /v1/members/{id}`, `POST /v1/leader/transfer`
- `GET /v1/status`, `GET /healthz`, `GET /readyz`, `GET /metrics`
- `GET /debug/raft-state`, `GET /debug/raft-events` (server-sent events)

Deduplicated HTTP deletes require the Go client or gRPC, because the HTTP delete endpoint does not read session identifiers. For deduplicated retries of the other HTTP writes, send a non-zero `client_id` and increasing `seq_num`.

### Errors

| Condition | gRPC | HTTP |
|---|---|---|
| Revision is compacted or in the future | `OutOfRange` | `410 Gone` |
| Invalid argument, empty key, or write in a read-only transaction | `InvalidArgument` | `400 Bad Request` |
| Proposal queue or uncommitted-byte limit reached | `ResourceExhausted` | `429 Too Many Requests`, `Retry-After: 1` |

### Go Client

```go
cli, err := client.New([]string{"127.0.0.1:9081", "127.0.0.1:9082", "127.0.0.1:9083"})
if err != nil {
    return err
}
defer cli.Close()

if err := cli.Put(ctx, "acct:a", []byte("100")); err != nil {
    return err
}
res, err := cli.Txn(ctx).
    If(client.Value("acct:a", "=", "100")).
    Then(client.OpPut("acct:a", "70"), client.OpPut("acct:b", "30")).
    Else(client.OpGet("acct:a")).
    Commit()
if err != nil {
    return err
}
fmt.Println(res.Succeeded, res.Revision)

old, err := cli.GetWithRevision(ctx, "acct:a", client.WithRevision(1))
_ = old
```

The package is `github.com/Kayd-06/quorumkv/client`. See the [API Reference](docs/src/api-reference.md) for the remaining methods.

## Measured Numbers

The earlier measurements in this section predate MVCC. They were taken in a Linux 6.12 x86_64 container (8 vCPUs, Intel Xeon, 15 GiB RAM, ext4 on virtualized `/dev/vdc`, `go1.27.3` — container environment, not bare-metal NVMe):

### 3-Node Localhost Cluster (gRPC, `fsync=true`, no `-race`, PR #3 baseline)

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
go test -race -short -v -timeout 5m ./server/...

# UI and command tests
go test -race ./ui/... ./cmd/...

# Deterministic simulation (Raft, membership, KV, transactions, and pipelining)
go test -race -v -timeout 15m ./sim/...

# Multi-process Jepsen linearizability suite (Porcupine)
go test -v -timeout 10m ./jepsen/...

# Reproducible 3- and 5-node benchmarks (fsync=true)
go run ./bench -csv bench/results.csv

# MVCC benchmarks
go run ./bench -mvcc -csv bench/results_mvcc.csv

# Replication pipelining OFF vs ON
bench/run_pipelining.sh
```

## Verification

`quorumkv` is verified at three levels: formal TLA+ model checking, deterministic in-memory simulation, and real multi-process Jepsen-style linearizability testing with [Porcupine](https://github.com/anishathalye/porcupine).

### TLA+ and TLC (`spec/`)

[`spec/quorumkv.tla`](spec/quorumkv.tla) models PreVote, replication, single-server membership changes with learners, snapshots, leadership transfer, and crash recovery. TLC checks `ElectionSafety`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, `CommittedEntriesNeverLost`, `OneConfChangeInFlight`, and `MembershipConsistent`. See [`spec/README.md`](spec/README.md) for download and run instructions.

| Config | Distinct states (local run) | Expected |
|---|---:|---|
| `spec/ci.cfg` | 356,529 | Pass |
| `spec/ci-snap-transfer.cfg` | 355,426 | Pass |
| `spec/ci-crash.cfg` | 353,155 | Pass |
| `spec/bug1097.cfg` | 12,373 | Fail with exit code 12 |

`bug1097.cfg` reproduces the seed-1097 membership-rollback bug with a 21-state counterexample; `TestMembershipRegressionSeed1097` guards the fix in Go. [`tla.yml`](.github/workflows/tla.yml) runs these four configurations in CI, and [`tla-nightly.yml`](.github/workflows/tla-nightly.yml) runs the larger `spec/nightly.cfg`.

### Deterministic simulation (`sim/`)

CI runs the simulator with the race detector:

| Test | Seeds | Coverage |
|---|---:|---|
| `TestSafetyAndLivenessManySeeds` | 1,200 | Core Raft under partitions, drops, crashes, and compaction |
| `TestMembershipChangesManySeeds` | 1,200 | Membership changes and leadership transfer |
| `TestPipeliningReorderLossManySeeds` | 150 | Pipelined replication with reordered and lost messages |
| `TestKVSimRandomizedTxnAndCompaction` | 40 | Transactions and MVCC compaction |
| `TestKVSimExactlyOnceAndLinearizableReads` | 20 | Exactly-once KV writes and linearizable reads |
| `TestKVSimTxnAtomicityUnderCrashRestart` | 10 | Transaction atomicity across crashes and restarts |

### What is checked (`jepsen/`)

- **Real N=5 OS processes**: Every chaos test compiles `./cmd/quorumkv` and launches 5 independent OS processes on localhost, each with its own WAL/snapshot data directory (`--sync=true`).
- **Zero-root per-link TCP proxy mesh (`jepsen/proxy.go`)**: Each node binds its gRPC listener and outbound transport dialer to a dedicated loopback IP (`127.0.0.101..106`), routing inter-node RPCs through `ProxyMesh` so the nemesis can drop, delay, and partition arbitrary directed links without root or `iptables`.
- **Porcupine models (`jepsen/model.go`)**:
  - `KVModel`: covers `Put`, `Get`, `Delete`, and `CAS`, partitioned by key.
  - `RegisterModel`: single-key linearizable register stress model.
  - `MVCCModel`: checks atomic transactions, historical reads, and compaction as one history, without partitioning by key.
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

MVCC verification adds `TestKVSimRandomizedTxnAndCompaction` (40 seeds, 640 steps, 157 compactions, 0 violations) and `TestJepsenMVCCTxnFaults` (621 ops, 2 faults, Porcupine `Ok`). `TestMVCCCheckerCatchesHalfAppliedTxn` confirms the checker rejects a half-applied transaction (`Illegal`).

An extended multi-process suite runs nightly with 60 seconds per scenario ([`jepsen-nightly.yml`](.github/workflows/jepsen-nightly.yml)).

## Benchmarks

### Leader Batching (3-Node and 5-Node, `fsync=true`, PR #5)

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

### MVCC Transactions and Historical Reads (`fsync=true`)

Measured with `go run ./bench -mvcc -csv bench/results_mvcc.csv`. A transaction counts as one operation regardless of how many keys it writes. These are single runs on a shared machine.

| Workload | Clients | 3-node ops/s | 5-node ops/s |
|---|---:|---:|---:|
| `put` | 32 | 9,919 | 9,385 |
| `txn_2ops` | 1 | 1,158 | 1,408 |
| `txn_2ops` | 8 | 4,010 | 4,089 |
| `txn_2ops` | 32 | 8,033 | 6,146 |
| `latest_read` | 8 | 17,159 | 12,935 |
| `hist_read` | 8 | 18,629 | 14,246 |
| `hist_after_compact` | 8 | 16,611 | 13,832 |

### Replication Pipelining OFF vs ON (`fsync=true`)

Reproduced with `bench/run_pipelining.sh`. The same binary runs with pipelining OFF (`--max-inflight-msgs=1`) and ON (default), three times per configuration. WAN-like runs add 20 ms one-way delay plus 0–5 ms of jitter to every inter-node link.

| Scenario | ON/OFF throughput |
|---|---:|
| WAN-like, 8–64 clients, including 2-key transactions at 32 clients | 1.55x–1.88x |
| WAN-like, 1 client | 1.09x–1.12x |
| Loopback LAN | 0.74x–1.01x |

On loopback LAN, pipelining was neutral to slightly slower, likely because WAL `fsync` dominates the round trip; this has not been profiled. All 180 runs completed with 0 operation errors. Full tables, including the slow-follower scenario, are in [docs/src/benchmarks.md](docs/src/benchmarks.md).

## Documentation

The [documentation site](https://kayd-06.github.io/quorumkv/) is built from `docs/src/`:

- [Quickstart](docs/src/quickstart.md) and [Architecture](docs/src/architecture.md)
- [Consistency Model](docs/src/consistency.md) and [Transactions and MVCC Revisions](docs/src/transactions.md)
- [API Reference](docs/src/api-reference.md)
- [Operations Guide](docs/src/ops-guide.md)
- [Verification](docs/src/verification.md) and [TLA+ Formal Specification](docs/src/tla-spec.md)
- [Benchmarks](docs/src/benchmarks.md)

Also see [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md), and [SECURITY.md](SECURITY.md).

## Limitations

- **Lease reads can be stale.** With `--lease-read`, a frozen lease clock or clock drift beyond the lease bound lets an isolated old leader serve stale values. Default ReadIndex reads do not depend on clocks and remain safe in this case.
- **Pipelining is slightly slower on a LAN.** Pipelining helps under WAN-like latency but measured 0.74x–1.01x of the non-pipelined throughput on loopback. Use `--max-inflight-msgs=1` to disable it.
- **TLA+ scope.** The specification omits ReadIndex, leader leases, client sessions, the KV state machine, and the pipelining in-flight window. These are covered by simulation and multi-process tests.
- **No nested transactions or key expiration.** Transactions are flat `compare` / `then` / `else` operations, and keys have no TTL.
- **Manual MVCC compaction.** Old key versions remain until a client calls `compact`.
- **Single cluster.** The keyspace is not sharded across multiple Raft groups.
- **Transport security.** gRPC connections use no built-in TLS, and the APIs have no built-in authentication. Bind to private interfaces or put the nodes behind a proxy that provides TLS and access control.
- **Downgrades.** v0.1.0 cannot read `QKV3` snapshots or the transaction and compaction log entries written by v0.2.0.

## Roadmap

- **PR #1 (merged)**: Core Raft engine (`raft/`) and deterministic fault-injecting simulation harness (`sim/`).
- **PR #2 (merged)**: Segmented CRC32C write-ahead log (`wal/`), atomic snapshots, `InstallSnapshot` RPC, log compaction, WAL fuzzing, and extended simulator.
- **PR #3 (merged)**: Key-value state machine, exactly-once client sessions, `ReadIndex` + leader-lease + stale reads, gRPC/HTTP API, Go client, `quorumkv`/`qkvctl` binaries, Docker Compose, multi-process integration tests, and benchmarks.
- **PR #4 (merged)**: Live single-server membership changes (Raft §4.1), learners & auto-promotion, graceful removal, `TimeoutNow` leadership transfer, `--join`, `qkvctl member`/`leader` CLI, 1,200-seed membership simulation, and multi-process 3->5->4->3 integration tests.
- **PR #5 (merged)**: Linearizability verification with Porcupine under real multi-process fault injection (Jepsen-style), leader proposal/ReadIndex batching, and 3-/5-node benchmarks.
- **PR #6 (merged)**: Embedded 3D cluster visualizer (`--ui-addr`, `cmd/qkvdemo`), mdBook documentation site on GitHub Pages, signed release pipeline (GoReleaser + GHCR + SBOM + Cosign + provenance), and repository governance.
- **PR #15 (merged)**: Corrected invalid GitHub Actions commit pins in the release workflow, including `sigstore/cosign-installer`, `docker/setup-qemu-action`, and `docker/metadata-action`.
- **[v0.1.0](https://github.com/Kayd-06/quorumkv/releases/tag/v0.1.0)**: First release, tagged at the PR #15 merge commit.
- **PR #16 (merged)**: TLA+ specification (`spec/quorumkv.tla`) with TLC model checking in CI and nightly runs, plus a counterexample reproducing the seed-1097 membership-rollback bug.
- **PR #17 (merged)**: MVCC storage (`kv/`) with per-key version histories, historical reads (`GetAt`, `ScanAt`), `QKV2` snapshots, and replicated compaction.
- **PR #18 (merged)**: Atomic multi-key `Txn`, snapshot-isolated `ReadTxn`, and `QKV3` snapshots.
- **PR #19 (merged)**: MVCC revisions, transactions, and compaction exposed through gRPC, HTTP/JSON, the Go client, and `qkvctl` (`get --rev`, `scan --rev`, `txn`, `compact`).
- **PR #20 (merged)**: Transaction and compaction verification with deterministic simulation and Porcupine (`MVCCModel`), plus MVCC API benchmarks.
- **PR #21 (merged)**: Per-follower `Progress` state machine and bounded replication pipelining (`raft/progress.go`).
- **PR #22 (merged)**: Write-path flow control: rejected proposals return gRPC `ResourceExhausted` or HTTP `429` with `Retry-After`; Go client retries with jittered backoff; new Prometheus metrics.
- **PR #23 (merged)**: Reproducible pipelining ON/OFF benchmarks (`bench/run_pipelining.sh`) for LAN, slow-follower, and WAN-like scenarios.
- **PR #24 (merged)**: Release preparation for v0.2.0: version bump, changelog, and upgrade notes.
- **[v0.2.0](https://github.com/Kayd-06/quorumkv/releases/tag/v0.2.0)**: Second release, tagged at the PR #24 merge commit.
- **PR #25 (merged)** and **PR #26 (merged)**: Backend fixes for snapshot metadata access, input validation, client retries, MVCC metrics, and SSE shutdown; visualizer fixes for single-node mode, SSE startup, MVCC log rendering, and node 6.
- **PRs #7–#14 (merged)**: Dependabot updates to GitHub Actions pins, `google.golang.org/protobuf`, and `google.golang.org/grpc`.
- **PR #27 (merged)**: Fixed a Jepsen proxy (`jepsen/proxy.go`) cleanup hang when a node re-registered, with a regression test.

## License

Apache-2.0. See [LICENSE](LICENSE).
