# API Reference

## gRPC Service (`proto/quorumkv.proto`)
- `Put(PutRequest) -> PutResponse`
- `Get(GetRequest) -> GetResponse` (`stale: true` opts into follower reads; `revision` selects a historical revision, 0 = latest). Responses include `revision`, `create_revision`, `mod_revision`, and `version`.
- `Delete(DeleteRequest) -> DeleteResponse`
- `CompareAndSwap(CASRequest) -> CASResponse`
- `Scan(ScanRequest) -> ScanResponse`
- `Txn(TxnRequest) -> TxnResponse` — atomic compare / then / else, proposed through Raft
- `ReadTxn(ReadTxnRequest) -> ReadTxnResponse` — read-only operations at one revision
- `Compact(CompactRequest) -> CompactResponse` — replicated MVCC compaction
- `Status(StatusRequest) -> StatusResponse`
- `AddMember(AddMemberRequest) -> AddMemberResponse`
- `RemoveMember(RemoveMemberRequest) -> RemoveMemberResponse`
- `TransferLeader(TransferLeaderRequest) -> TransferLeaderResponse`

## HTTP / JSON API (`--http-addr`)
- `PUT /v1/kv/{key}` — body: raw value bytes
- `GET /v1/kv/{key}?stale=true&rev=N` — returns JSON with `found`, `value`, `revision`, `create_revision`, `mod_revision`, and `version`
- `DELETE /v1/kv/{key}`
- `POST /v1/cas/{key}` — JSON `{expected_exists, expected_value, new_value}`
- `GET /v1/scan?prefix=&start=&end=&limit=&stale=false&rev=N`
- `POST /v1/txn` — JSON `{compare, then, else}`
- `POST /v1/readtxn` — JSON `{revision, ops, stale}`
- `POST /v1/compact` — JSON `{revision}`

Compacted or future revisions return HTTP `410 Gone`. Invalid transaction
operations return HTTP `400 Bad Request`. The matching gRPC codes are
`OutOfRange` and `InvalidArgument`.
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

## MVCC and transactions

See [Transactions and MVCC Revisions](transactions.md) for the revision model,
the fluent Go transaction builder, and `qkvctl txn` syntax.

```go
res, err := cli.Txn(ctx).
    If(client.Value("acct:a", "=", "100")).
    Then(client.OpPut("acct:a", "70"), client.OpPut("acct:b", "80")).
    Else(client.OpGet("acct:a")).
    Commit()

old, err := cli.GetWithRevision(ctx, "acct:a", client.WithRevision(2))
_, err = cli.Compact(ctx, 4)
```
