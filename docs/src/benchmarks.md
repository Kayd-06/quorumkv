# Benchmarks

Measured via `go run ./bench -csv bench/results.csv` on `linux/amd64` (8 CPUs, `go1.27.3`, local TCP loopback, `fsync=true`).

PR #5 introduced leader proposal & ReadIndex batching (`raft.RawNode.ProposeBatch` + draining up to 64 queued requests per `processReady()` / WAL `fsync`).

## 3-Node Cluster (`fsync=true`)

| Workload | Concurrency | Before (ops/s) | Before p50 / p99 | After (ops/s) | After p50 / p99 | Speedup |
|---|---:|---:|---|---:|---|---:|
| PUT | 1 | 823 | 1.08 ms / 2.78 ms | 1,111 | 0.82 ms / 1.71 ms | 1.35x |
| PUT | 8 | 1,755 | 4.43 ms / 8.44 ms | 3,910 | 1.84 ms / 3.78 ms | 2.23x |
| PUT | 32 | 2,505 | 11.67 ms / 25.87 ms | 9,215 | 3.20 ms / 7.96 ms | 3.68x |
| PUT | 64 | 2,656 | 23.33 ms / 37.27 ms | 4,780 | 15.28 ms / 19.31 ms | 1.80x |
| GET (ReadIndex) | 1 | 3,032 | 0.29 ms / 1.31 ms | 2,959 | 0.29 ms / 1.23 ms | 0.98x |
| GET (ReadIndex) | 8 | 10,807 | 0.54 ms / 2.78 ms | 13,574 | 0.45 ms / 1.72 ms | 1.26x |
| GET (ReadIndex) | 32 | 16,584 | 1.56 ms / 5.29 ms | 25,977 | 0.97 ms / 2.65 ms | 1.57x |
| GET (LeaderLease) | 1 | 5,802 | 0.17 ms / 0.58 ms | 7,465 | 0.12 ms / 0.45 ms | 1.29x |
| GET (LeaderLease) | 8 | 29,307 | 0.22 ms / 0.72 ms | 32,100 | 0.21 ms / 0.67 ms | 1.10x |
| GET (LeaderLease) | 32 | 50,631 | 0.48 ms / 1.87 ms | 53,795 | 0.45 ms / 1.69 ms | 1.06x |

## 5-Node Cluster (`fsync=true`)

| Workload | Concurrency | Before (ops/s) | Before p50 / p99 | After (ops/s) | After p50 / p99 | Speedup |
|---|---:|---:|---|---:|---|---:|
| PUT | 1 | 1,006 | 0.83 ms / 2.25 ms | 1,043 | 0.86 ms / 1.98 ms | 1.04x |
| PUT | 8 | 811 | 9.64 ms / 18.01 ms | 3,032 | 2.64 ms / 4.70 ms | 3.74x |
| PUT | 32 | 1,113 | 28.06 ms / 55.74 ms | 7,308 | 4.29 ms / 7.78 ms | 6.57x |
| PUT | 64 | 1,236 | 51.39 ms / 71.04 ms | 10,596 | 5.94 ms / 10.45 ms | 8.57x |
| GET (ReadIndex) | 1 | 2,903 | 0.27 ms / 1.28 ms | 2,778 | 0.31 ms / 1.27 ms | 0.96x |
| GET (ReadIndex) | 8 | 11,739 | 0.48 ms / 2.26 ms | 12,136 | 0.50 ms / 2.00 ms | 1.03x |
| GET (ReadIndex) | 32 | 20,514 | 1.24 ms / 4.44 ms | 23,406 | 1.11 ms / 2.95 ms | 1.14x |
| GET (LeaderLease) | 1 | 7,405 | 0.13 ms / 0.39 ms | 8,542 | 0.11 ms / 0.38 ms | 1.15x |
| GET (LeaderLease) | 8 | 37,206 | 0.18 ms / 0.65 ms | 33,628 | 0.21 ms / 0.75 ms | 0.90x |
| GET (LeaderLease) | 32 | 57,417 | 0.46 ms / 1.85 ms | 60,395 | 0.43 ms / 1.72 ms | 1.05x |

At 3-node PUT concurrency 64 (6,400 ops), throughput dipped relative to concurrency 32 because `SnapshotThreshold=5000` triggered an automatic mid-benchmark snapshot compaction.


## MVCC transactions, historical reads, and compaction

Measured with `go run ./bench -mvcc -csv bench/results_mvcc.csv` on `linux/amd64` (8 CPUs, `go1.27.3`, local TCP loopback, `fsync=true`). Each row is one cluster started for that workload. Throughput is completed client operations per second. A transaction counts as one operation regardless of how many keys it writes.

`txn_Nops` is an unconditional transaction that puts N keys. `hist_read` reads a key at a revision captured after seeding. `hist_after_compact` compacts to that revision first, then reads at the compaction floor (the floor itself remains readable). `put_after_compact` and `txn_after_compact_2ops` compact to the current revision before the measured writes.

### 3-node cluster

| Workload | Clients | Ops | Throughput (ops/s) | p50 | p99 |
|---|---:|---:|---:|---:|---:|
| put | 1 | 200 | 1222 | 0.728 ms | 1.573 ms |
| put | 8 | 640 | 3895 | 2.040 ms | 3.483 ms |
| put | 32 | 1280 | 9919 | 3.034 ms | 5.886 ms |
| txn_2ops | 1 | 200 | 1158 | 0.762 ms | 1.993 ms |
| txn_2ops | 8 | 640 | 4010 | 1.801 ms | 4.107 ms |
| txn_2ops | 32 | 1280 | 8033 | 3.776 ms | 6.665 ms |
| txn_4ops | 8 | 640 | 3781 | 1.781 ms | 4.309 ms |
| txn_8ops | 8 | 640 | 4351 | 1.666 ms | 3.699 ms |
| latest_read | 8 | 640 | 17159 | 0.353 ms | 1.614 ms |
| hist_read | 8 | 640 | 18629 | 0.306 ms | 1.170 ms |
| hist_after_compact | 8 | 320 | 16611 | 0.352 ms | 1.383 ms |
| put_after_compact | 8 | 640 | 5459 | 1.437 ms | 3.057 ms |
| txn_after_compact_2ops | 8 | 640 | 5099 | 1.368 ms | 2.878 ms |

### 5-node cluster

| Workload | Clients | Ops | Throughput (ops/s) | p50 | p99 |
|---|---:|---:|---:|---:|---:|
| put | 1 | 200 | 1429 | 0.609 ms | 1.600 ms |
| put | 8 | 640 | 3996 | 1.910 ms | 3.447 ms |
| put | 32 | 1280 | 9385 | 3.088 ms | 6.364 ms |
| txn_2ops | 1 | 200 | 1408 | 0.602 ms | 1.682 ms |
| txn_2ops | 8 | 640 | 4089 | 1.783 ms | 3.834 ms |
| txn_2ops | 32 | 1280 | 6146 | 5.169 ms | 9.629 ms |
| txn_4ops | 8 | 640 | 3261 | 2.173 ms | 4.853 ms |
| txn_8ops | 8 | 640 | 2932 | 2.556 ms | 4.940 ms |
| latest_read | 8 | 640 | 12935 | 0.443 ms | 2.089 ms |
| hist_read | 8 | 640 | 14246 | 0.404 ms | 1.725 ms |
| hist_after_compact | 8 | 320 | 13832 | 0.409 ms | 1.647 ms |
| put_after_compact | 8 | 640 | 3465 | 2.307 ms | 4.323 ms |
| txn_after_compact_2ops | 8 | 640 | 2964 | 2.353 ms | 6.223 ms |

These are single runs on a shared machine, so small differences between nearby rows are not meaningful. A 2-key transaction is close to a plain put at low and moderate client counts. At 32 clients, the transaction workload is slower than plain puts, especially on 5 nodes. On 5 nodes, increasing a transaction from 2 to 8 puts lowers throughput. The 3-node 8-put row did not show that drop in this run.

## Replication Pipelining Performance (`fsync=true`)

The same-binary comparison below, with pipelining OFF (`--max-inflight-msgs=1`) and ON (default), shows that pipelining improves throughput by **1.55x-1.88x** under WAN-like latency with 8-64 clients, including the 2-op transactions at 32 clients. On loopback LAN it is neutral to slightly slower (0.74x-1.01x). The likely reason is that on loopback, WAL `fsync` dominates the round trip; this explanation has not been profiled. See [Replication Pipelining OFF vs ON (Cluster Benchmarks)](#replication-pipelining-off-vs-on-cluster-benchmarks) for the full tables and commands.

Earlier single-run, cross-commit numbers previously shown here (`26fbe4c` vs `2a9fe08`) have been superseded by these repeated same-binary results.

### Raft Core Microbenchmarks

```bash
go test -bench='BenchmarkInflights|BenchmarkPipelined' -benchmem -count=1 ./raft/ -run='^$'
```

- `BenchmarkInflightsAddFree-8`: `4.452 ns/op`, `0 B/op`, `0 allocs/op`
- `BenchmarkPipelinedProposeAndAck-8`: `994.3 ns/op`, `656 B/op`, `7 allocs/op`


## Replication Pipelining OFF vs ON (Cluster Benchmarks)

This compares replication pipelining **OFF** (`--max-inflight-msgs=1`, so the leader keeps at most one unacknowledged `AppendEntries` per follower) with pipelining **ON** (the default `MaxInflightMsgs=256`) **on the same commit**. Both modes run the same `quorumkv` binary and differ only in that flag. Each cluster is made of real `quorumkv` processes (`fsync=true`) whose inter-node traffic passes through the per-link TCP proxy from the Jepsen harness. Clients connect straight to the nodes' gRPC ports, so only node-to-node links are delayed.

Scenarios:

- **LAN**: no injected delay.
- **1 slow follower**: 50 ms one-way delay on both links between the leader and one follower.
- **WAN-like**: 20 ms one-way base delay plus 0-5 ms of uniform random jitter on every inter-node link, in both directions.

Each configuration ran **3 times**, with 100 operations per client. OFF and ON alternate which runs first, and each run starts a fresh cluster. The tables show the **median** with the **min-max spread** in brackets. Throughput counts successful operations only. All 180 runs completed with **0 operation errors**.

The box is shared, and other processes were running during the measurement (load average was about 0.3-3.6). Treat differences smaller than the spread as noise. The 1-client runs are short (100 operations), so their percentiles are coarse.

Reproduce (writes `bench/results_pipelining_raw.csv`, `bench/results_pipelining.csv`, and `bench/results_pipelining.md`):

```bash
bench/run_pipelining.sh          # 3 repeats, 100 ops per client
bench/run_pipelining.sh 5 200    # custom repeats and ops per client
# equivalent manual steps:
go run ./bench -pipelining -repeats 3 -ops-per-client 100 -csv bench/results_pipelining_raw.csv
go run ./bench/pipelining_summary.go bench/results_pipelining_raw.csv bench/results_pipelining.csv bench/results_pipelining.md
```

![Pipelining OFF vs ON median throughput](assets/pipelining-throughput.svg)

### Scenario: lan

| Nodes | Workload | Clients | OFF ops/s median [min-max] | ON ops/s median [min-max] | ON/OFF | OFF p50 ms | ON p50 ms | OFF p99 ms | ON p99 ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | put | 1 | 958 [947-1059] | 915 [863-941] | 0.96x | 0.99 [0.93-1.02] | 1.01 [1.01-1.11] | 1.69 [1.37-1.82] | 1.75 [1.66-2.18] |
| 3 | put | 8 | 3980 [3979-4804] | 3611 [3444-4169] | 0.91x | 1.82 [1.49-1.90] | 2.00 [1.78-2.07] | 3.98 [3.41-4.83] | 4.92 [3.70-5.17] |
| 3 | put | 32 | 12631 [12377-14228] | 11068 [10927-11613] | 0.88x | 2.33 [2.10-2.48] | 2.73 [2.64-2.74] | 4.29 [4.09-5.29] | 5.05 [4.63-5.57] |
| 3 | put | 64 | 17848 [16939-19784] | 16823 [14708-21850] | 0.94x | 3.42 [3.06-3.52] | 3.66 [2.79-4.01] | 6.28 [5.70-6.77] | 7.32 [5.31-10.06] |
| 3 | txn2 | 32 | 11503 [10955-11517] | 11613 [10180-11700] | 1.01x | 2.66 [2.60-2.74] | 2.65 [2.58-3.00] | 4.91 [4.60-5.74] | 5.12 [4.46-5.74] |
| 5 | put | 1 | 813 [719-839] | 714 [661-721] | 0.88x | 1.10 [1.08-1.22] | 1.31 [1.27-1.38] | 3.17 [2.32-4.02] | 2.69 [2.28-3.10] |
| 5 | put | 8 | 3768 [3204-3888] | 2801 [2781-2961] | 0.74x | 1.95 [1.94-2.34] | 2.59 [2.47-2.68] | 4.56 [3.15-4.57] | 5.01 [4.92-6.08] |
| 5 | put | 32 | 9736 [9721-10089] | 8231 [7720-8622] | 0.85x | 3.11 [2.89-3.12] | 3.65 [3.45-3.92] | 5.54 [5.23-6.33] | 7.55 [6.50-7.72] |
| 5 | put | 64 | 14590 [14190-18213] | 12763 [12440-13924] | 0.87x | 4.09 [3.20-4.32] | 4.71 [4.37-4.79] | 7.75 [7.11-8.01] | 9.48 [9.05-11.06] |
| 5 | txn2 | 32 | 9754 [8417-11700] | 7613 [7279-7646] | 0.78x | 3.16 [2.59-3.58] | 3.97 [3.92-4.17] | 5.39 [4.87-7.33] | 7.97 [6.83-8.00] |

### Scenario: slow_follower_50ms

| Nodes | Workload | Clients | OFF ops/s median [min-max] | ON ops/s median [min-max] | ON/OFF | OFF p50 ms | ON p50 ms | OFF p99 ms | ON p99 ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | put | 1 | 1105 [1022-1249] | 1083 [1039-1117] | 0.98x | 0.87 [0.78-0.88] | 0.87 [0.86-0.89] | 1.48 [1.17-2.12] | 1.47 [1.47-3.32] |
| 3 | put | 8 | 5092 [4734-5496] | 5066 [3966-5242] | 0.99x | 1.46 [1.31-1.55] | 1.48 [1.44-1.82] | 2.62 [2.56-2.81] | 2.84 [2.34-5.78] |
| 3 | put | 32 | 13037 [12000-14194] | 13272 [12662-14224] | 1.02x | 2.35 [2.14-2.52] | 2.31 [2.18-2.38] | 3.95 [3.60-4.05] | 4.71 [3.47-5.25] |
| 3 | put | 64 | 16726 [12951-19947] | 20632 [16546-22586] | 1.23x | 3.39 [3.09-4.38] | 2.78 [2.65-3.67] | 10.27 [5.33-12.65] | 7.18 [6.91-8.64] |
| 3 | txn2 | 32 | 13319 [10883-13713] | 12682 [10908-15938] | 0.95x | 2.29 [2.24-2.75] | 2.27 [1.94-2.52] | 3.94 [3.93-6.83] | 6.47 [3.66-7.28] |
| 5 | put | 1 | 833 [824-1086] | 763 [537-907] | 0.92x | 1.13 [0.86-1.16] | 1.09 [0.99-1.21] | 1.92 [1.50-3.00] | 2.63 [1.99-2.95] |
| 5 | put | 8 | 4354 [4046-4357] | 3404 [3052-4001] | 0.78x | 1.72 [1.72-1.81] | 2.15 [1.89-2.23] | 3.04 [2.94-3.27] | 6.48 [3.35-7.33] |
| 5 | put | 32 | 12181 [12097-13708] | 11028 [9975-11895] | 0.91x | 2.45 [2.17-2.45] | 2.72 [2.51-3.02] | 4.32 [4.24-5.78] | 4.85 [4.74-5.19] |
| 5 | put | 64 | 16191 [15709-17494] | 14414 [13768-14458] | 0.89x | 3.72 [3.47-3.87] | 4.24 [4.23-4.39] | 7.02 [5.84-7.44] | 8.13 [7.57-10.00] |
| 5 | txn2 | 32 | 9700 [9660-10111] | 8085 [7998-9176] | 0.83x | 3.11 [2.92-3.16] | 3.69 [3.22-3.79] | 5.50 [5.48-6.62] | 6.37 [6.27-8.04] |

### Scenario: wan_20ms_jitter5ms

| Nodes | Workload | Clients | OFF ops/s median [min-max] | ON ops/s median [min-max] | ON/OFF | OFF p50 ms | ON p50 ms | OFF p99 ms | ON p99 ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | put | 1 | 8 [8-8] | 9 [8-9] | 1.09x | 128.29 [117.62-133.77] | 110.02 [101.33-120.89] | 187.29 [178.07-188.22] | 167.37 [163.26-168.53] |
| 3 | put | 8 | 42 [42-42] | 74 [68-78] | 1.78x | 183.74 [183.08-185.46] | 104.96 [95.20-116.58] | 301.12 [298.78-310.82] | 171.60 [160.07-177.10] |
| 3 | put | 32 | 178 [175-181] | 301 [277-304] | 1.70x | 175.10 [175.08-178.70] | 96.59 [93.61-110.71] | 290.76 [276.67-306.34] | 177.34 [165.10-178.04] |
| 3 | put | 64 | 328 [323-338] | 616 [593-625] | 1.88x | 190.51 [186.39-193.04] | 95.86 [94.30-98.20] | 322.58 [305.63-323.67] | 181.89 [163.38-184.92] |
| 3 | txn2 | 32 | 174 [166-180] | 304 [301-314] | 1.75x | 180.25 [171.57-188.35] | 94.88 [94.75-96.06] | 295.67 [294.86-305.17] | 161.59 [161.43-165.61] |
| 5 | put | 1 | 7 [7-7] | 8 [8-8] | 1.12x | 141.18 [137.59-141.22] | 123.69 [119.95-123.79] | 183.87 [182.72-186.64] | 174.50 [156.50-176.04] |
| 5 | put | 8 | 41 [41-44] | 65 [65-68] | 1.60x | 189.66 [180.69-191.75] | 123.60 [115.80-124.62] | 272.86 [263.41-295.44] | 164.56 [162.29-164.82] |
| 5 | put | 32 | 167 [167-177] | 273 [273-277] | 1.64x | 190.93 [185.90-191.34] | 114.45 [114.42-116.62] | 267.17 [256.49-280.01] | 163.31 [162.46-165.07] |
| 5 | put | 64 | 338 [332-346] | 542 [540-581] | 1.60x | 185.83 [179.89-187.65] | 116.98 [107.33-117.16] | 292.18 [271.89-299.66] | 166.04 [159.71-166.15] |
| 5 | txn2 | 32 | 172 [166-178] | 268 [266-272] | 1.55x | 181.01 [178.16-186.63] | 120.72 [116.28-121.36] | 280.39 [280.33-291.57] | 165.44 [163.24-167.76] |


### Takeaways

- **WAN-like latency is where pipelining pays off.** With 8-64 clients, ON reaches **1.60x-1.88x** the OFF throughput on both 3 and 5 nodes. Median p50 latency drops by roughly 35-50% (for example, 3-node, 64 clients: 190.5 ms OFF vs 95.9 ms ON). The 2-op transaction workload at 32 clients shows the same pattern: 1.75x on 3 nodes and 1.55x on 5 nodes.
- **A single client gains little** (1.09x on 3 nodes, 1.12x on 5 nodes over the WAN). A client that waits for each write to commit before sending the next one rarely has a second batch ready to pipeline.
- **On the LAN, pipelining did not help, and ON measured modestly slower.** The ON/OFF throughput ratio was 0.88x-1.01x on 3 nodes and 0.74x-0.88x on 5 nodes. With one slow follower the picture is similar (0.78x-1.02x), except for 3 nodes with 64 clients, where ON reached 1.23x but the spreads are wide. On loopback LAN, pipelining is therefore neutral to slightly slower. The likely reason is that WAL `fsync` dominates the round trip, so waiting for one acknowledgement costs little. This explanation has not been profiled. These LAN gaps are larger than the run-to-run spread in several rows, so they are probably real on this host.
- **One slow follower does not stall commits.** Both modes stay at LAN-like latencies (p50 of about 1-4 ms), because a commit only needs the leader plus the healthy followers.
- **Why pipelining helps most under latency:** without pipelining, the leader sends one `AppendEntries` to a follower and waits for its acknowledgement before sending the next. Each follower link therefore carries about one batch per round trip, and under WAN latency that round trip is tens to hundreds of milliseconds. With pipelining, the leader keeps sending later batches while earlier ones are still in flight, up to the inflight window. Concurrent clients supply those batches, which is why the gain grows with client count and with link latency.
