# quorumkv Benchmarks (3-node and 5-node)

Environment: `linux/amd64`, 8 CPUs, `go1.27.3`, local TCP loopback, `fsync=true` (every Raft WAL append is synced to disk).

Reproduce:
```bash
go run ./bench -csv bench/results.csv
```

## Optimization in PR #5: Leader Proposal & ReadIndex Batching

Before this PR, `server.Server.run()` processed one proposal or ReadIndex request per `processReady()` iteration — causing `N` concurrent writes to trigger `N` separate `bcastAppend()` rounds and `N` separate WAL `fsync` calls.

In PR #5, `raft.RawNode.ProposeBatch` and `server.Server.run()` drain up to 64 queued proposals (or 64 queued ReadIndex requests) from the channel before a single `bcastAppend()` and a single WAL `Save()` + `fsync()`.

## Before vs After Comparison

### 3-Node Cluster (`fsync=true`)

| Workload | Concurrency | Before (ops/s) | Before p50 | Before p99 | After (ops/s) | After p50 | After p99 | Speedup |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PUT | 1 | 823 | 1.08 ms | 2.78 ms | 1,111 | 0.82 ms | 1.71 ms | 1.35x |
| PUT | 8 | 1,755 | 4.43 ms | 8.44 ms | 3,910 | 1.84 ms | 3.78 ms | 2.23x |
| PUT | 32 | 2,505 | 11.67 ms | 25.87 ms | 9,215 | 3.20 ms | 7.96 ms | 3.68x |
| PUT | 64 | 2,656 | 23.33 ms | 37.27 ms | 4,780 | 15.28 ms | 19.31 ms | 1.80x |
| GET (ReadIndex) | 1 | 3,032 | 0.29 ms | 1.31 ms | 2,959 | 0.29 ms | 1.23 ms | 0.98x |
| GET (ReadIndex) | 8 | 10,807 | 0.54 ms | 2.78 ms | 13,574 | 0.45 ms | 1.72 ms | 1.26x |
| GET (ReadIndex) | 32 | 16,584 | 1.56 ms | 5.29 ms | 25,977 | 0.97 ms | 2.65 ms | 1.57x |
| GET (LeaderLease) | 1 | 5,802 | 0.17 ms | 0.58 ms | 7,465 | 0.12 ms | 0.45 ms | 1.29x |
| GET (LeaderLease) | 8 | 29,307 | 0.22 ms | 0.72 ms | 32,100 | 0.21 ms | 0.67 ms | 1.10x |
| GET (LeaderLease) | 32 | 50,631 | 0.48 ms | 1.87 ms | 53,795 | 0.45 ms | 1.69 ms | 1.06x |

### 5-Node Cluster (`fsync=true`)

| Workload | Concurrency | Before (ops/s) | Before p50 | Before p99 | After (ops/s) | After p50 | After p99 | Speedup |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PUT | 1 | 1,006 | 0.83 ms | 2.25 ms | 1,043 | 0.86 ms | 1.98 ms | 1.04x |
| PUT | 8 | 811 | 9.64 ms | 18.01 ms | 3,032 | 2.64 ms | 4.70 ms | 3.74x |
| PUT | 32 | 1,113 | 28.06 ms | 55.74 ms | 7,308 | 4.29 ms | 7.78 ms | 6.57x |
| PUT | 64 | 1,236 | 51.39 ms | 71.04 ms | 10,596 | 5.94 ms | 10.45 ms | 8.57x |
| GET (ReadIndex) | 1 | 2,903 | 0.27 ms | 1.28 ms | 2,778 | 0.31 ms | 1.27 ms | 0.96x |
| GET (ReadIndex) | 8 | 11,739 | 0.48 ms | 2.26 ms | 12,136 | 0.50 ms | 2.00 ms | 1.03x |
| GET (ReadIndex) | 32 | 20,514 | 1.24 ms | 4.44 ms | 23,406 | 1.11 ms | 2.95 ms | 1.14x |
| GET (LeaderLease) | 1 | 7,405 | 0.13 ms | 0.39 ms | 8,542 | 0.11 ms | 0.38 ms | 1.15x |
| GET (LeaderLease) | 8 | 37,206 | 0.18 ms | 0.65 ms | 33,628 | 0.21 ms | 0.75 ms | 0.90x |
| GET (LeaderLease) | 32 | 57,417 | 0.46 ms | 1.85 ms | 60,395 | 0.43 ms | 1.72 ms | 1.05x |

Notes:
- All numbers are real measurements in the container environment (shared host SSD/filesystem, loopback TCP).
- At 3-node PUT concurrency 64 (6,400 ops), throughput dipped relative to concurrency 32 (4,780 vs 9,215 ops/s) because `SnapshotThreshold=5000` triggered an automatic mid-benchmark snapshot compaction.
- Raw CSV outputs are checked in at `bench/results_before_batching.csv` and `bench/results.csv`.
