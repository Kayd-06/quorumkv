# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Segmented append-only WAL (`wal/`) implementing `raft.Storage` with length-framed CRC32C records, segment rotation, group-commit `fsync` batching, torn-tail truncation on restart, and mid-log corruption detection (`ErrCorrupted`).
- Atomic snapshot files (`temp -> fsync -> rename -> dir fsync`), `Snapshot` metadata (`Index`, `Term`, `ConfState`), `InstallSnapshot` RPC, and safe obsolete-segment deletion on log compaction.
- `FuzzDecodeRecord` fuzz test and WAL/snapshot benchmarks (`fsync` vs `no-sync`, 10k-entry recovery, 64 KiB snapshot install).
- Extended deterministic simulator (`sim/`) with `SimulatedDisk` ("lose unsynced writes" crash faults), real-disk `wal.Store` crash-recovery test, periodic compaction, lagging-follower `InstallSnapshot` catch-up, and 1,200-seed invariant verification under `-race`.
- From-scratch deterministic Raft consensus core (`raft/`) with `RawNode` (`Tick`/`Step`/`Propose`/`Ready`/`Advance`) and `Node` (`ApplyCh`).
- Randomized election timeouts, PreVote extension, AppendEntries fast conflict backoff, and current-term commit enforcement.
- Table-driven unit tests, benchmarks, and pinned GitHub Actions CI (`go vet`, `staticcheck`, `-race`, and simulation seeds).
