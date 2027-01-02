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

## Replication Pipelining (3-Node Writes, `fsync=true`)

Measured on the same host (`linux/amd64`, 8 CPUs, `go1.27.3`, local TCP loopback, `fsync=true`) before (`26fbe4c`) and after (`2a9fe08`) adding per-follower `Progress` states and optimistic pipelining:

```bash
go run ./bench -mvcc -csv bench/results_mvcc.csv
```

| Workload | Clients | Ops | Before (ops/s) | Before p50 / p99 | After (ops/s) | After p50 / p99 | Speedup |
|---|---:|---:|---:|---|---:|---|---:|
| 3-node put | 1 | 200 | 1,074 | 0.838 ms / 1.810 ms | 1,660 | 0.533 ms / 1.265 ms | 1.55x |
| 3-node put | 8 | 640 | 4,360 | 1.778 ms / 2.970 ms | 7,467 | 0.977 ms / 1.902 ms | 1.71x |
| 3-node put | 32 | 1,280 | 9,917 | 3.105 ms / 4.999 ms | 18,869 | 1.659 ms / 3.473 ms | 1.90x |

### Raft Core Microbenchmarks

```bash
go test -bench='BenchmarkInflights|BenchmarkPipelined' -benchmem -count=1 ./raft/ -run='^$'
```

- `BenchmarkInflightsAddFree-8`: `4.452 ns/op`, `0 B/op`, `0 allocs/op`
- `BenchmarkPipelinedProposeAndAck-8`: `994.3 ns/op`, `656 B/op`, `7 allocs/op`
