package jepsen

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/anishathalye/porcupine"
)

// RunMVCCWorkload drives atomic pair writes, latest and historical ReadTxn,
// and occasional compaction, recording an MVCC Porcupine history.
func RunMVCCWorkload(ctx context.Context, c *Cluster, clients int, seed int64) ([]porcupine.Operation, error) {
	var (
		mu  sync.Mutex
		ops []porcupine.Operation
		seq atomic.Uint64
		wg  sync.WaitGroup
	)
	addrs := c.DirectAddrs()
	record := func(clientID int, call, ret int64, in MVCCInput, out MVCCOutput) {
		mu.Lock()
		ops = append(ops, porcupine.Operation{ClientId: clientID, Input: in, Call: call, Output: out, Return: ret})
		mu.Unlock()
	}

	for cid := 0; cid < clients; cid++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			cli, err := client.New(addrs)
			if err != nil {
				return
			}
			defer cli.Close()
			rng := rand.New(rand.NewSource(seed + int64(clientID)*997))
			type seen struct {
				rev   uint64
				token string
			}
			var history []seen

			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				roll := rng.Intn(100)
				opCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
				call := time.Now().UnixNano()
				var in MVCCInput
				var out MVCCOutput

				switch {
				case roll < 45:
					token := fmt.Sprintf("t-%d-%d", clientID, seq.Add(1))
					in = MVCCInput{Op: OpTxn, Then: []TxnStep{
						{Type: "put", Key: "pair:L", Value: token},
						{Type: "put", Key: "pair:R", Value: token},
					}}
					res, err := cli.Txn(opCtx).Then(client.OpPut("pair:L", token), client.OpPut("pair:R", token)).Commit()
					if err != nil {
						out = MVCCOutput{Unknown: true}
					} else {
						out = MVCCOutput{Succeeded: res.Succeeded, Revision: res.Revision}
						if res.Succeeded && res.Revision > 0 {
							history = append(history, seen{rev: res.Revision, token: token})
						}
					}
				case roll < 75:
					in = MVCCInput{Op: OpReadTxn, Keys: []string{"pair:L", "pair:R"}}
					res, err := cli.ReadTxn(opCtx, 0, []client.Op{client.OpGet("pair:L"), client.OpGet("pair:R")})
					if err != nil {
						out = mvccErr(err)
					} else {
						out = MVCCOutput{Revision: res.Revision, Reads: readsFromTxn(res.Responses, []string{"pair:L", "pair:R"})}
					}
				case roll < 92 && len(history) > 0:
					pick := history[rng.Intn(len(history))]
					in = MVCCInput{Op: OpReadTxn, Rev: pick.rev, Keys: []string{"pair:L", "pair:R"}}
					res, err := cli.ReadTxn(opCtx, pick.rev, []client.Op{client.OpGet("pair:L"), client.OpGet("pair:R")})
					if err != nil {
						out = mvccErr(err)
						if out.Unknown {
							// keep unknown
						}
					} else {
						out = MVCCOutput{Revision: res.Revision, Reads: readsFromTxn(res.Responses, []string{"pair:L", "pair:R"})}
					}
				default:
					if len(history) == 0 {
						cancel()
						continue
					}
					pick := history[rng.Intn(len(history))]
					in = MVCCInput{Op: OpCompact, Rev: pick.rev}
					res, err := cli.Compact(opCtx, pick.rev)
					if err != nil {
						out = mvccErr(err)
					} else {
						out = MVCCOutput{Compacted: res.CompactedRevision, Revision: res.Revision}
					}
				}
				ret := time.Now().UnixNano()
				cancel()
				record(clientID, call, ret, in, out)
				time.Sleep(10 * time.Millisecond)
			}
		}(cid)
	}
	wg.Wait()
	return ops, nil
}

func readsFromTxn(rs []client.TxnOpResult, keys []string) []MVCCRead {
	out := make([]MVCCRead, len(keys))
	for i, key := range keys {
		out[i] = MVCCRead{Key: key}
		if i < len(rs) {
			out[i].Found = rs[i].Found
			if rs[i].Found {
				out[i].Value = string(rs[i].KV.Value)
			}
		}
	}
	return out
}

func mvccErr(err error) MVCCOutput {
	switch {
	case errors.Is(err, client.ErrCompacted):
		return MVCCOutput{ErrKind: "compacted"}
	case errors.Is(err, client.ErrFutureRevision):
		return MVCCOutput{ErrKind: "future"}
	default:
		return MVCCOutput{Unknown: true}
	}
}
