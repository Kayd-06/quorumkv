package sim

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"
	"testing"

	"github.com/Kayd-06/quorumkv/kv"
	"github.com/Kayd-06/quorumkv/raft"
)

// TestKVSimExactlyOnceAndLinearizableReads runs a 5-node deterministic
// cluster with a replicated kv.Store on every node, injecting partitions,
// crashes, and leader changes while a client executes sequential CAS counter
// increments (retrying with the same ClientID/SeqNum on failure) and
// ReadIndex linearizable reads. It asserts:
//   - Exactly-once: no retried increment ever applies twice.
//   - No stale reads: every confirmed ReadIndex read observes at least the
//     latest acknowledged counter value.
func TestKVSimExactlyOnceAndLinearizableReads(t *testing.T) {
	numSeeds := 20
	if testing.Short() {
		numSeeds = 5
	}

	for seed := int64(1); seed <= int64(numSeeds); seed++ {
		cfg := DefaultConfig(seed+5000, 5)
		cfg.DropRate = 0.03
		cfg.DuplicateRate = 0.03
		cfg.MinDelay = 0
		cfg.MaxDelay = 2
		cfg.CompactEvery = 0 // Managed via kv.Store snapshots below

		c, err := NewCluster(cfg)
		if err != nil {
			t.Fatal(err)
		}

		// Attach a kv.Store to each node and track its applied index.
		stores := make(map[raft.NodeID]*kv.Store, len(c.Peers()))
		kvApplied := make(map[raft.NodeID]uint64, len(c.Peers()))
		for _, id := range c.Peers() {
			stores[id] = kv.NewStore()
		}

		// Helper to apply newly committed normal entries to each live node's kv.Store.
		syncKVStores := func() {
			for _, id := range c.Peers() {
				if c.crashed[id] {
					// On crash, reset volatile kv.Store to the node's durable snapshot.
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
						t.Fatalf("seed=%d read entries [%d,%d]: %v", seed, kvApplied[id]+1, target, err)
					}
					for _, e := range ents {
						if e.Type == raft.EntryNormal && len(e.Data) > 0 {
							if _, err := stores[id].ApplyBytes(e.Data); err != nil {
								t.Fatalf("seed=%d apply kv entry %d: %v", seed, e.Index, err)
							}
						}
						kvApplied[id] = e.Index
					}
				}
			}
		}

		// Wait for initial leader.
		_, lead, err := c.RunUntilLeader(100)
		if err != nil || lead == 0 {
			t.Fatalf("seed=%d no initial leader: %v", seed, err)
		}

		const clientID uint64 = 777
		var seq uint64
		expectedVal := 0

		// Initialize counter = "0".
		seq++
		initCmd := kv.EncodeCommand(kv.Command{
			Op: kv.OpPut, ClientID: clientID, SeqNum: seq, Key: "counter", Value: []byte("0"),
		})
		if err := c.Propose(lead, initCmd); err != nil {
			t.Fatalf("seed=%d init put: %v", seed, err)
		}
		if err := c.RunTicks(20, false); err != nil {
			t.Fatal(err)
		}
		syncKVStores()

		// Perform 12 sequential CAS increments with simulated retries & leader kills.
		for step := range 12 {
			seq++
			prevStr := strconv.Itoa(expectedVal)
			nextStr := strconv.Itoa(expectedVal + 1)
			cmdBytes := kv.EncodeCommand(kv.Command{
				Op:             kv.OpCAS,
				ClientID:       clientID,
				SeqNum:         seq,
				Key:            "counter",
				ExpectedExists: true,
				ExpectedValue:  []byte(prevStr),
				Value:          []byte(nextStr),
			})

			// Propose to leader, then intentionally propose a duplicate retry AND
			// occasionally crash the leader mid-flight to stress dedup across failover.
			acked := false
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
				if err := c.Propose(lead, cmdBytes); err != nil {
					_ = c.RunTicks(5, false)
					continue
				}
				// On even steps, send a duplicate retry with the exact same (clientID, seq)
				// and crash the old leader on retry==0 to force failover + dedup.
				if retry == 0 && step%3 == 0 {
					_ = c.Propose(lead, cmdBytes) // Duplicate submission!
					if err := c.RunTicks(3, false); err != nil {
						t.Fatal(err)
					}
					c.Crash(lead)
					if err := c.RunTicks(40, false); err != nil {
						t.Fatal(err)
					}
					if err := c.Restart(lead); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := c.RunTicks(15, false); err != nil {
						t.Fatal(err)
					}
				}
				syncKVStores()

				// Check via ReadIndex on current leader whether our increment committed!
				lead = c.Leader()
				if lead == 0 {
					continue
				}
				var readCtx [8]byte
				binary.BigEndian.PutUint64(readCtx[:], seq)
				_ = c.PopReadStates(lead)
				if err := c.ReadIndex(lead, readCtx[:]); err != nil {
					continue
				}
				// Pump ticks until ReadState confirms leadership at readIdx.
				var readIdx uint64
				confirmed := false
				for range 30 {
					for _, rs := range c.PopReadStates(lead) {
						if bytes.Equal(rs.RequestCtx, readCtx[:]) {
							readIdx = rs.Index
							confirmed = true
						}
					}
					if confirmed {
						break
					}
					if err := c.Step(false); err != nil {
						t.Fatal(err)
					}
					syncKVStores()
					if c.crashed[lead] {
						break
					}
				}
				if !confirmed {
					continue
				}
				// Wait until leader's kv.Store applied >= readIdx.
				for range 20 {
					syncKVStores()
					if kvApplied[lead] >= readIdx {
						break
					}
					if err := c.Step(false); err != nil {
						t.Fatal(err)
					}
				}
				syncKVStores()
				if kvApplied[lead] < readIdx {
					continue
				}
				valBytes, ok := stores[lead].Get("counter")
				if !ok {
					t.Fatalf("seed=%d ReadIndex read missed counter key", seed)
				}
				gotVal, err := strconv.Atoi(string(valBytes))
				if err != nil {
					t.Fatalf("seed=%d invalid counter value %q", seed, valBytes)
				}
				// Linearizability check: read MUST NEVER return a value < expectedVal,
				// and exactly-once check: value MUST NEVER jump past expectedVal+1!
				if gotVal < expectedVal {
					t.Fatalf("seed=%d STALE READ: ReadIndex returned %d < last acked %d", seed, gotVal, expectedVal)
				}
				if gotVal > expectedVal+1 {
					t.Fatalf("seed=%d DUPLICATE APPLY: counter jumped from %d to %d", seed, expectedVal, gotVal)
				}
				if gotVal == expectedVal+1 {
					expectedVal = gotVal
					acked = true
					break
				}
			}
			if !acked {
				t.Fatalf("seed=%d step=%d failed to commit increment %d after retries", seed, step, expectedVal+1)
			}
		}

		if expectedVal != 12 {
			t.Fatalf("seed=%d final counter = %d, want 12", seed, expectedVal)
		}
		_ = fmt.Sprintf("seed=%d ok", seed)
	}
}
