# Transactions and MVCC Revisions

quorumkv assigns every successful mutation a monotonically increasing **revision**.
Each key version records the revision that created the key (`create_revision`),
the revision that last modified it (`mod_revision`), and how many times it has
been modified since it was created (`version`).

Reads of the latest revision are linearizable by default: the server confirms
leadership with ReadIndex before reading local state. A historical read at a
specific revision uses the same confirmation, so it never observes a revision
newer than the committed state. Pass `stale=true` (or `--stale`) to skip that
confirmation and read the local applied state.

A read at a revision below the compaction floor fails with `ErrCompacted`
(gRPC `OutOfRange`, HTTP `410 Gone`). A read at a revision above the current
revision fails with `ErrFutureRevision` (also gRPC `OutOfRange`).

## Atomic transactions

A transaction is a single Raft entry with three parts:

- **compare**: predicates that must all hold. Targets are `value`, `version`,
  `create_revision`, `mod_revision`, and `exists`. Operators are `=`, `!=`,
  `<`, and `>`.
- **then**: operations run when every comparison succeeds.
- **else**: operations run when any comparison fails.

Operations are `get`, `range`, `put`, and `delete`. A transaction that writes
advances the global revision once. Nested transactions are not supported.

### Go client

```go
res, err := cli.Txn(ctx).
    If(client.Value("acct:a", "=", "100"), client.Value("acct:b", "=", "50")).
    Then(client.OpPut("acct:a", "70"), client.OpPut("acct:b", "80")).
    Else(client.OpGet("acct:a")).
    Commit()
if err != nil {
    return err
}
fmt.Printf("succeeded=%v revision=%d\n", res.Succeeded, res.Revision)
```

### qkvctl

`qkvctl txn` reads the transaction from stdin, in the same section style as
`etcdctl txn`:

```bash
./bin/qkvctl txn <<'EOF'
compares:
value("acct:a") = "100"
value("acct:b") = "50"

success requests:
put acct:a 70
put acct:b 80

failure requests:
get acct:a
EOF
```

The command prints `SUCCESS` or `FAILURE`, the revision, and the responses of
the branch that ran.

### HTTP

```bash
curl -X POST http://127.0.0.1:8081/v1/txn \
  -H 'Content-Type: application/json' \
  -d '{
    "compare": [
      {"key":"acct:a","target":"value","op":"=","value":"100"},
      {"key":"acct:b","target":"value","op":"=","value":"50"}
    ],
    "then": [
      {"type":"put","key":"acct:a","value":"70"},
      {"type":"put","key":"acct:b","value":"80"}
    ],
    "else": [{"type":"get","key":"acct:a"}]
  }'
```

## Historical reads

```bash
./bin/qkvctl get --rev 2 acct:a
./bin/qkvctl scan --prefix acct: --rev 2
```

```go
old, err := cli.GetWithRevision(ctx, "acct:a", client.WithRevision(2))
snap, err := cli.ReadTxn(ctx, 2, []client.Op{
    client.OpGet("acct:a"),
    client.OpGet("acct:b"),
})
```

`ReadTxn` evaluates every read-only operation at one revision, so the results
are a consistent snapshot. `revision` 0 means the latest committed revision.

```bash
curl -X POST http://127.0.0.1:8081/v1/readtxn \
  -H 'Content-Type: application/json' \
  -d '{"revision":2,"ops":[{"type":"get","key":"acct:a"},{"type":"get","key":"acct:b"}]}'

curl "http://127.0.0.1:8081/v1/kv/acct:a?rev=2"
curl "http://127.0.0.1:8081/v1/scan?prefix=acct:&rev=2"
```

## Compaction

Compaction discards key history superseded before the given revision. It is a
replicated command, so every replica applies the same floor.

```bash
./bin/qkvctl compact 4
```

```go
res, err := cli.Compact(ctx, 4)
if errors.Is(err, client.ErrCompacted) {
    // revision is already below the compaction floor
}
```

```bash
curl -X POST http://127.0.0.1:8081/v1/compact \
  -H 'Content-Type: application/json' \
  -d '{"revision":4}'
```

After compacting to revision 4, a read at revision 2 returns `ErrCompacted`.
A read at revision 4 still succeeds.
