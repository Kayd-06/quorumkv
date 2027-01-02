package sim

import (
	"fmt"
	"math/rand"
	"strconv"
	"testing"

	"github.com/Kayd-06/quorumkv/kv"
	"github.com/Kayd-06/quorumkv/raft"
)

// TestKVSimRandomizedTxnAndCompaction runs randomized multi-key transfers and
// replicated MVCC compaction across many seeds, with drops, duplicates, and
// leader crashes. Every live replica is checked at every retained revision for
// balance conservation, and a transfer counter detects double application.
func TestKVSimRandomizedTxnAndCompaction(t *testing.T) {
	numSeeds := 40
	if testing.Short() {
		numSeeds = 8
	}
	const stepsPerSeed = 16
	const numAccounts = 4
	const initBal = 100
	const totalMoney = numAccounts * initBal
	acctKey := func(i int) string { return "acct:" + strconv.Itoa(i) }

	totalSteps := 0
	totalCompactions := 0
	violations := 0

	for seed := int64(1); seed <= int64(numSeeds); seed++ {
		rng := rand.New(rand.NewSource(seed * 7919))
		cfg := DefaultConfig(seed+12000, 5)
		cfg.DropRate = 0.04
		cfg.DuplicateRate = 0.04
		cfg.MinDelay = 0
		cfg.MaxDelay = 2
		cfg.CompactEvery = 0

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

		const clientID uint64 = 4242
		var seq uint64
		seq++
		initOps := make([]kv.TxnOp, 0, numAccounts+1)
		for i := range numAccounts {
			initOps = append(initOps, kv.TxnOp{Type: kv.TxnOpPut, Key: acctKey(i), Value: []byte(strconv.Itoa(initBal))})
		}
		initOps = append(initOps, kv.TxnOp{Type: kv.TxnOpPut, Key: "acct:transfers", Value: []byte("0")})
		if err := c.Propose(lead, kv.EncodeCommand(kv.Command{
			Op: kv.OpTxn, ClientID: clientID, SeqNum: seq, Txn: &kv.Txn{Then: initOps},
		})); err != nil {
			t.Fatalf("seed=%d init: %v", seed, err)
		}
		if err := c.RunTicks(25, false); err != nil {
			t.Fatal(err)
		}
		syncKVStores()

		readLeader := func() *kv.Store {
			id := c.Leader()
			if id == 0 || c.crashed[id] {
				return nil
			}
			return stores[id]
		}
		readInt := func(st *kv.Store, key string) (int, bool) {
			v, ok := st.Get(key)
			if !ok {
				return 0, false
			}
			n, err := strconv.Atoi(string(v))
			if err != nil {
				return 0, false
			}
			return n, true
		}

		committedTransfers := 0
		checkReplicas := func(where string) {
			var refRev uint64
			var refCompact uint64
			haveRef := false
			for _, id := range c.Peers() {
				if c.crashed[id] {
					continue
				}
				st := stores[id]
				if !haveRef {
					refRev = st.Revision()
					refCompact = st.CompactedRevision()
					haveRef = true
				} else if st.Revision() != refRev || st.CompactedRevision() != refCompact {
					// Replicas may lag; only compare nodes that have caught up to the max later.
				}
				start := st.CompactedRevision()
				if start == 0 {
					start = 1
				}
				for r := start; r <= st.Revision(); r++ {
					tr, err := st.ReadTxn(r, []kv.TxnOp{{Type: kv.TxnOpRange, Prefix: "acct:"}})
					if err != nil {
						violations++
						t.Errorf("seed=%d %s node=%d ReadTxn(%d): %v", seed, where, id, r, err)
						continue
					}
					sum := 0
					for _, it := range tr.Responses[0].Items {
						if it.Key == "acct:transfers" {
							continue
						}
						bal, err := strconv.Atoi(string(it.Value))
						if err != nil {
							violations++
							t.Errorf("seed=%d %s node=%d bad balance %q", seed, where, id, it.Value)
							continue
						}
						sum += bal
					}
					if sum != totalMoney {
						violations++
						t.Errorf("seed=%d %s node=%d rev=%d conservation violated: sum=%d want %d", seed, where, id, r, sum, totalMoney)
					}
				}
			}
		}

		for step := range stepsPerSeed {
			totalSteps++
			src := rng.Intn(numAccounts)
			dst := rng.Intn(numAccounts)
			for dst == src {
				dst = rng.Intn(numAccounts)
			}
			amt := 1 + rng.Intn(15)

			var srcBefore, dstBefore int
			observed := false
			for attempt := 0; attempt < 20 && !observed; attempt++ {
				syncKVStores()
				st := readLeader()
				if st == nil {
					c.HealAll()
					_ = c.RestartAll()
					_, _, _ = c.RunUntilLeader(80)
					_ = c.RunTicks(10, false)
					continue
				}
				var ok1, ok2 bool
				srcBefore, ok1 = readInt(st, acctKey(src))
				dstBefore, ok2 = readInt(st, acctKey(dst))
				observed = ok1 && ok2
			}
			if !observed {
				t.Fatalf("seed=%d step=%d could not observe balances", seed, step)
			}
			if srcBefore < amt {
				amt = srcBefore
			}
			seq++
			nextCount := committedTransfers + 1
			cmd := kv.EncodeCommand(kv.Command{
				Op: kv.OpTxn, ClientID: clientID, SeqNum: seq,
				Txn: &kv.Txn{
					Compare: []kv.Compare{
						{Key: acctKey(src), Target: kv.CompareValue, Op: kv.CompareEqual, BytesValue: []byte(strconv.Itoa(srcBefore))},
						{Key: acctKey(dst), Target: kv.CompareValue, Op: kv.CompareEqual, BytesValue: []byte(strconv.Itoa(dstBefore))},
						{Key: "acct:transfers", Target: kv.CompareValue, Op: kv.CompareEqual, BytesValue: []byte(strconv.Itoa(committedTransfers))},
					},
					Then: []kv.TxnOp{
						{Type: kv.TxnOpPut, Key: acctKey(src), Value: []byte(strconv.Itoa(srcBefore - amt))},
						{Type: kv.TxnOpPut, Key: acctKey(dst), Value: []byte(strconv.Itoa(dstBefore + amt))},
						{Type: kv.TxnOpPut, Key: "acct:transfers", Value: []byte(strconv.Itoa(nextCount))},
					},
				},
			})

			committed := false
			for retry := 0; retry < 10 && !committed; retry++ {
				lead = c.Leader()
				if lead == 0 || c.crashed[lead] {
					c.HealAll()
					_ = c.RestartAll()
					_, lead, _ = c.RunUntilLeader(80)
					if lead == 0 {
						continue
					}
				}
				_ = c.Propose(lead, cmd)
				if rng.Intn(2) == 0 {
					_ = c.Propose(lead, cmd) // duplicate retry, same seq
				}
				if rng.Intn(5) == 0 {
					c.Crash(lead)
					_ = c.RunTicks(20, false)
					_ = c.Restart(lead)
				}
				if err := c.RunTicks(20, false); err != nil {
					t.Fatal(err)
				}
				syncKVStores()
				st := readLeader()
				if st == nil {
					continue
				}
				got, ok := readInt(st, "acct:transfers")
				if !ok {
					continue
				}
				if got > nextCount {
					violations++
					t.Errorf("seed=%d step=%d double apply: transfers=%d want <= %d", seed, step, got, nextCount)
					committed = true
					break
				}
				if got == nextCount {
					committed = true
				}
			}
			if !committed {
				t.Fatalf("seed=%d step=%d transfer did not commit", seed, step)
			}
			committedTransfers = nextCount

			if rng.Intn(4) == 0 {
				syncKVStores()
				st := readLeader()
				if st != nil && st.Revision() > st.CompactedRevision()+1 {
					floor := st.CompactedRevision()
					span := st.Revision() - floor
					target := floor + 1 + uint64(rng.Intn(int(span)))
					if target > st.Revision() {
						target = st.Revision()
					}
					if l := c.Leader(); l != 0 && target > 0 {
						seq++
						_ = c.Propose(l, kv.EncodeCommand(kv.Command{
							Op: kv.OpCompact, ClientID: clientID, SeqNum: seq, CompactRev: target,
						}))
						_ = c.RunTicks(15, false)
						syncKVStores()
						totalCompactions++
					}
				}
			}
			checkReplicas(fmt.Sprintf("step=%d", step))
		}

		c.HealAll()
		_ = c.RestartAll()
		if err := c.RunTicks(60, false); err != nil {
			t.Fatal(err)
		}
		syncKVStores()
		checkReplicas("final")

		var rev uint64
		var compact uint64
		first := true
		for _, id := range c.Peers() {
			st := stores[id]
			if first {
				rev, compact = st.Revision(), st.CompactedRevision()
				first = false
				continue
			}
			if st.Revision() != rev || st.CompactedRevision() != compact {
				violations++
				t.Errorf("seed=%d replica %d diverged: rev=%d compact=%d, want rev=%d compact=%d",
					seed, id, st.Revision(), st.CompactedRevision(), rev, compact)
			}
			got, ok := readInt(st, "acct:transfers")
			if !ok || got != committedTransfers {
				violations++
				t.Errorf("seed=%d replica %d transfers=%d ok=%v, want %d", seed, id, got, ok, committedTransfers)
			}
		}
		c.Close()
	}

	t.Logf("randomized txn sim: seeds=%d steps=%d compactions=%d violations=%d", numSeeds, totalSteps, totalCompactions, violations)
	if violations != 0 {
		t.Fatalf("violations=%d", violations)
	}
}
