# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- From-scratch deterministic Raft consensus core (`raft/`) with `RawNode` (`Tick`/`Step`/`Propose`/`Ready`/`Advance`) and `Node` (`ApplyCh`).
- Randomized election timeouts, PreVote extension, AppendEntries fast conflict backoff, and current-term commit enforcement.
- Pluggable `Storage` (with `MemoryStorage`) and `Transport` interfaces.
- Deterministic fault-injecting network and cluster simulator (`sim/`) supporting message drops, delays/reordering, duplicates, symmetric and asymmetric partitions, and crashes/restarts.
- Per-step invariant checking for Election Safety, Log Matching, Leader Completeness, State Machine Safety, and post-heal Liveness across 1,200 seeded runs.
- Table-driven unit tests, benchmarks, and pinned GitHub Actions CI (`go vet`, `staticcheck`, `-race`, and simulation seeds).
