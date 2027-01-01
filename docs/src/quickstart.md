# Quickstart

## 1. Launch the Interactive 5-Node 3D Demo

The fastest way to see quorumkv in action is `qkvdemo`, which compiles `quorumkv`, boots 5 real OS processes wired through a zero-root TCP proxy mesh, seeds initial keys, and opens the embedded 3D telemetry console:

```bash
go run ./cmd/qkvdemo --ui-addr 127.0.0.1:8090
# Open http://127.0.0.1:8090
```

From the console you can click any 3D link to partition or heal it, click any node tower to `SIGKILL` / restart / transfer leadership, write and delete live KV keys, and watch real `AppendEntries`, `PreVote`/`RequestVote`, and `InstallSnapshot` RPCs fly across the ring.

![quorumkv 3D Visualizer — Network Partition](assets/02-partition-split.png)

## 2. Run a 3-Node Cluster with Docker Compose

```bash
docker compose up --build
```

## 3. Use `qkvctl`

```bash
go build -o bin/qkvctl ./cmd/qkvctl

./bin/qkvctl --endpoints 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 put greeting "hello raft"
./bin/qkvctl --endpoints 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 get greeting
./bin/qkvctl --endpoints 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 cas greeting "hello raft" "hello quorumkv"
./bin/qkvctl --endpoints 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 status
```

## 4. Run a Single Node with the Embedded UI

```bash
go run ./cmd/quorumkv --id 1 --grpc-addr 127.0.0.1:7001 --http-addr 127.0.0.1:8001 --ui-addr 127.0.0.1:8090 --data-dir /tmp/qkv-1
```
