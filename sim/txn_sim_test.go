package sim

import (
	"strconv"
	"testing"

	"github.com/Kayd-06/quorumkv/kv"
	"github.com/Kayd-06/quorumkv/raft"
)

// TestKVSimTxnAtomicityUnderCrashRestart verifies multi-key atomic OpTxn
// transfers across a 5-node Raft cluster under message drops, duplicates,
// leader crashes/restarts, Raft snapshots, and MVCC compaction.
//
// Invariant checked on every live replica at every uncompacted revision:
//   - Conservation / atomicity: sum(acct:0..acct:3) == 400 (no partial debit/credit).
//   - Exactly-once: duplicate client retries with the same (ClientID, SeqNum)
//     never double-apply a transfer.
func TestKVSimTxnAtomicityUnderCrashRestart(t *testing.T) {
	numSeeds := 10
	if testing.Short() {
		numSeeds = 4
	}

	const numAccounts = 4
	const initBal = 100
	const totalMoney = numAccounts * initBal
	acctKey := func(i int) string { return "acct:" + strconv.Itoa(i) }

	for seed := int64(1); seed <= int64(numSeeds); seed++ {
		cfg := DefaultConfig(seed+9000, 5)
		cfg.DropRate = 0.03
		cfg.DuplicateRate = 0.03
		cfg.MinDelay = 0
		cfg.MaxDelay = 2
		cfg.CompactEvery = 0 // Managed explicitly via kv.Store snapshots below

		c, err := NewCluster(cfg)
		if err != nil {
			t.Fatal(err)
		}

		stores := make(map[raft.NodeID]*kv.Store, len(c.Peers()))
		kvApplied := make(map[raft.NodeID]uint64, len(c.Peers()))
		for _, id := range c.Peers() {
			stores[id] = kv.NewStore()
		}

		syncKVStores := func() {
			for _, id := range c.Peers() {
				if c.crashed[id] {
					stores[id] = kv.NewStore()
					kvApplied[id] = 0
					if snap, err := c.Storage(id).Snapshot(); err == nil && !snap.IsEmpty() {
						_ = stores[id].Restore(snap.Data)
						kvApplied[id] = snap.Metadata.Index
					}
					continue
				}
				target := c.lastApplied[id]
				if target <= kvApplied[id] {
					continue
				}
				first, _ := c.Storage(id).FirstIndex()
				if kvApplied[id]+1 < first {
					snap, err := c.Storage(id).Snapshot()
					if err == nil && !snap.IsEmpty() {
						if err := stores[id].Restore(snap.Data); err != nil {
							t.Fatalf("seed=%d restore kv snapshot: %v", seed, err)
						}
						kvApplied[id] = snap.Metadata.Index
					}
				}
				if target > kvApplied[id] {
					ents, err := c.Storage(id).Entries(kvApplied[id]+1, target+1)
					if err != nil {
						t.Fatalf("seed=%d read entries: %v", seed, err)
					}
					for _, e := range ents {
						if e.Type == raft.EntryNormal && len(e.Data) > 0 {
							if _, err := stores[id].ApplyBytes(e.Data); err != nil {
								t.Fatalf("seed=%d apply entry %d: %v", seed, e.Index, err)
							}
						}
						kvApplied[id] = e.Index
					}
				}
			}
		}

		_, lead, err := c.RunUntilLeader(100)
		if err != nil || lead == 0 {
			t.Fatalf("seed=%d no initial leader: %v", seed, err)
		}

		const clientID uint64 = 9001
		var seq uint64

		// Initialize all 4 accounts atomically in a single OpTxn (rev 1).
		seq++
		initOps := make([]kv.TxnOp, numAccounts)
		for i := range numAccounts {
			initOps[i] = kv.TxnOp{Type: kv.TxnOpPut, Key: acctKey(i), Value: []byte(strconv.Itoa(initBal))}
		}
		if err := c.Propose(lead, kv.EncodeCommand(kv.Command{
			Op:       kv.OpTxn,
			ClientID: clientID,
			SeqNum:   seq,
			Txn:      &kv.Txn{Then: initOps},
		})); err != nil {
			t.Fatalf("seed=%d init txn: %v", seed, err)
		}
		if err := c.RunTicks(25, false); err != nil {
			t.Fatal(err)
		}
		syncKVStores()

		expected := [numAccounts]int{initBal, initBal, initBal, initBal}

		// Execute 10 multi-key atomic transfers with duplicate retries, leader kills,
		// Raft log compaction, and MVCC compaction.
		for step := range 10 {
			src := step % numAccounts
			dst := (step + 1) % numAccounts
			amt := 10
			seq++

			srcBefore := strconv.Itoa(expected[src])
			dstBefore := strconv.Itoa(expected[dst])
			srcAfter := strconv.Itoa(expected[src] - amt)
			dstAfter := strconv.Itoa(expected[dst] + amt)

			txnCmd := kv.EncodeCommand(kv.Command{
				Op:       kv.OpTxn,
				ClientID: clientID,
				SeqNum:   seq,
				Txn: &kv.Txn{
					Compare: []kv.Compare{
						{Key: acctKey(src), Target: kv.CompareValue, Op: kv.CompareEqual, BytesValue: []byte(srcBefore)},
						{Key: acctKey(dst), Target: kv.CompareValue, Op: kv.CompareEqual, BytesValue: []byte(dstBefore)},
					},
					Then: []kv.TxnOp{
						{Type: kv.TxnOpPut, Key: acctKey(src), Value: []byte(srcAfter)},
						{Type: kv.TxnOpPut, Key: acctKey(dst), Value: []byte(dstAfter)},
					},
				},
			})

			committed := false
			for retry := range 8 {
				lead = c.Leader()
				if lead == 0 {
					c.HealAll()
					_ = c.RestartAll()
					_, lead, _ = c.RunUntilLeader(80)
					if lead == 0 {
						continue
					}
				}
				if err := c.Propose(lead, txnCmd); err != nil {
					_ = c.RunTicks(10, false)
					continue
				}
				// Propose an intentional duplicate retry on the same SeqNum to test dedup.
				_ = c.Propose(lead, txnCmd)

				// Crash the leader mid-flight on selected steps.
				if retry == 0 && (step == 2 || step == 6) {
					c.Crash(lead)
					_ = c.RunTicks(30, false)
					_ = c.Restart(lead)
				}
				if err := c.RunTicks(25, false); err != nil {
					t.Fatal(err)
				}
				syncKVStores()

				lead = c.Leader()
				if lead != 0 && !c.crashed[lead] {
					if v, ok := stores[lead].Get(acctKey(src)); ok && string(v) == srcAfter {
						committed = true
						break
					}
				}
			}
			if !committed {
				t.Fatalf("seed=%d step=%d transfer failed to commit", seed, step)
			}
			expected[src] -= amt
			expected[dst] += amt

			// Trigger Raft state-machine snapshot + log compaction mid-run.
			if step == 4 {
				for _, id := range c.Peers() {
					if c.crashed[id] || kvApplied[id] == 0 {
						continue
					}
					snapData, err := stores[id].Snapshot()
					if err != nil {
						t.Fatalf("seed=%d kv snapshot: %v", seed, err)
					}
					idx := kvApplied[id]
					if term, err := c.Storage(id).Term(idx); err == nil {
						_ = c.Storage(id).SaveSnapshot(raft.Snapshot{
							Metadata: raft.SnapshotMetadata{
								Index:     idx,
								Term:      term,
								ConfState: c.nodes[id].ConfStateAt(idx),
							},
							Data: snapData,
						})
						_ = c.Storage(id).Compact(idx)
					}
				}
			}
			// Trigger replicated MVCC compaction mid-run.
			if step == 7 {
				if l := c.Leader(); l != 0 && stores[l].Revision() > 3 {
					seq++
					_ = c.Propose(l, kv.EncodeCommand(kv.Command{
						Op:         kv.OpCompact,
						ClientID:   clientID,
						SeqNum:     seq,
						CompactRev: 3,
					}))
					_ = c.RunTicks(20, false)
					syncKVStores()
				}
			}
		}

		// Final catch-up and invariant verification across all live nodes and all uncompacted revisions.
		c.HealAll()
		_ = c.RestartAll()
		if err := c.RunTicks(60, false); err != nil {
			t.Fatal(err)
		}
		syncKVStores()

		for _, id := range c.Peers() {
			st := stores[id]
			startRev := st.CompactedRevision()
			if startRev == 0 {
				startRev = 1
			}
			for r := startRev; r <= st.Revision(); r++ {
				tr, err := st.ReadTxn(r, []kv.TxnOp{{Type: kv.TxnOpRange, Prefix: "acct:"}})
				if err != nil {
					t.Fatalf("seed=%d node=%d ReadTxn(rev=%d): %v", seed, id, r, err)
				}
				sum := 0
				for _, it := range tr.Responses[0].Items {
					bal, err := strconv.Atoi(string(it.Value))
					if err != nil {
						t.Fatalf("seed=%d node=%d bad balance %q", seed, id, it.Value)
					}
					sum += bal
				}
				if sum != totalMoney {
					t.Fatalf("seed=%d node=%d rev=%d atomicity violated: sum=%d, want %d (items=%+v)",
						seed, id, r, sum, totalMoney, tr.Responses[0].Items)
				}
			}
			// Final balances must match expected exactly (proving exactly-once dedup).
			for i := range numAccounts {
				v, ok := st.Get(acctKey(i))
				if !ok || string(v) != strconv.Itoa(expected[i]) {
					t.Fatalf("seed=%d node=%d final %s=%q (ok=%v), want %d",
						seed, id, acctKey(i), v, ok, expected[i])
				}
			}
		}
		c.Close()
	}
}
