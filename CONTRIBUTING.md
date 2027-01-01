# Contributing to quorumkv

Thank you for your interest in contributing to **quorumkv**.

## Development Workflow
1. Fork the repository and create a topic branch off `main`.
2. Make focused changes with tests covering both happy paths and failure modes.
3. Run the local verification checks before opening a pull request:
   ```bash
   go build ./...
   go vet ./...
   go test -race ./raft/... ./wal/... ./kv/... ./client/...
   go test -race -short ./server/...
   go test -race ./sim/...
   ```
4. If you modify `proto/quorumkv.proto`, regenerate protobuf bindings via `./scripts/gen-proto.sh`.
5. Keep `README.md` text-only; place visual documentation and screenshots under `docs/src/`.

## Pull Requests
- All code changes go through pull requests for review rather than direct pushes to `main`.
- Include reproduction steps, simulation seeds, or Porcupine artifacts when fixing consensus or linearizability bugs.
