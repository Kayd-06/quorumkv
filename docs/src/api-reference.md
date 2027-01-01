# API Reference

## gRPC Service (`proto/quorumkv.proto`)
- `Put(PutRequest) -> PutResponse`
- `Get(GetRequest) -> GetResponse` (`stale: true` opts into follower reads)
- `Delete(DeleteRequest) -> DeleteResponse`
- `CompareAndSwap(CASRequest) -> CASResponse`
- `Scan(ScanRequest) -> ScanResponse`
- `Status(StatusRequest) -> StatusResponse`
- `AddMember(AddMemberRequest) -> AddMemberResponse`
- `RemoveMember(RemoveMemberRequest) -> RemoveMemberResponse`
- `TransferLeader(TransferLeaderRequest) -> TransferLeaderResponse`

## HTTP / JSON API (`--http-addr`)
- `PUT /v1/kv/{key}` — body: raw value bytes
- `GET /v1/kv/{key}?stale=true` — returns JSON `{key, value, found}`
- `DELETE /v1/kv/{key}`
- `POST /v1/cas/{key}` — JSON `{expected_exists, expected_value, new_value}`
- `GET /v1/scan?prefix=&start=&end=&limit=&stale=false`
- `GET /v1/status`
- `GET /v1/members`, `POST /v1/members`, `DELETE /v1/members/{id}`
- `POST /v1/leader/transfer`
- `GET /debug/raft-state` — live node state & recent replicated log entries
- `GET /debug/raft-events` — Server-Sent Events (SSE) stream of live Raft RPCs & role transitions

## Go Client (`client/`)
```go
cli, err := client.New([]string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"})
defer cli.Close()

_ = cli.Put(ctx, "k", []byte("v"))
val, found, _ := cli.Get(ctx, "k")                    // ReadIndex (linearizable)
val, found, _ = cli.Get(ctx, "k", client.WithStale()) // Stale follower read
res, _ := cli.CompareAndSwap(ctx, "k", true, []byte("v"), []byte("v2"))
```
