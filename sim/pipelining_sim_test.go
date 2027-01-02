package sim

import (
	"fmt"
	"testing"
)

// TestPipeliningReorderLossManySeeds exercises optimistic replication
// pipelining under heavy message reordering, packet loss, duplication, tight
// inflight count/byte caps, log compaction, and node crashes across many seeds.
func TestPipeliningReorderLossManySeeds(t *testing.T) {
	numSeeds := 150
	if testing.Short() {
		numSeeds = 40
	}

	var totalSteps int64
	var totalProposals int
	var totalSnapshots int
	var totalDropped int
	violations := 0

	for seed := int64(1); seed <= int64(numSeeds); seed++ {
		numNodes := 3
		if seed%2 == 0 {
			numNodes = 5
		}
		cfg := DefaultConfig(seed+20000, numNodes)
		cfg.MaxEntriesPerMsg = 4
		cfg.MaxSizePerMsg = 256
		cfg.MaxInflightMsgs = 4
		cfg.MaxInflightBytes = 1024
		cfg.DropRate = 0.12
		cfg.DuplicateRate = 0.08
		cfg.MinDelay = 0
		cfg.MaxDelay = 6
		cfg.CompactEvery = 10
		cfg.PartitionProb = 0.02
		cfg.CrashProb = 0.01

		c, err := NewCluster(cfg)
		if err != nil {
			t.Fatalf("seed=%d NewCluster: %v", seed, err)
		}

		// Drive bursts of back-to-back proposals so multiple AppendEntries stay in flight.
		for round := 0; round < 20; round++ {
			if lead := c.Leader(); lead != 0 {
				for k := 0; k < 4; k++ {
					payload := fmt.Appendf(nil, "seed-%d-round-%d-op-%d-padding-bytes-for-size-cap", seed, round, k)
					if err := c.Propose(lead, payload); err == nil {
						totalProposals++
					}
				}
			}
			if err := c.RunTicks(10, true); err != nil {
				violations++
				t.Errorf("seed=%d round=%d invariant violation: %v", seed, round, err)
				break
			}
		}

		// Heal and confirm liveness & convergence.
		c.HealAll()
		_ = c.RestartAll()
		if err := c.RunTicks(120, false); err != nil {
			violations++
			t.Errorf("seed=%d heal invariant violation: %v", seed, err)
		}
		if _, lead, err := c.RunUntilLeader(80); err != nil || lead == 0 {
			violations++
			t.Errorf("seed=%d failed to converge to a leader after heal: %v", seed, err)
		} else {
			if err := c.Propose(lead, []byte("final-liveness-check")); err == nil {
				totalProposals++
			}
			if err := c.RunTicks(60, false); err != nil {
				violations++
				t.Errorf("seed=%d final commit check: %v", seed, err)
			}
		}

		st := c.Stats()
		totalSteps += int64(st.Steps)
		totalSnapshots += st.SnapshotsInstalled
		totalDropped += st.MessagesDropped
		c.Close()
	}

	t.Logf("pipelining reorder/loss sim: seeds=%d steps=%d proposals=%d snapshots=%d dropped=%d violations=%d",
		numSeeds, totalSteps, totalProposals, totalSnapshots, totalDropped, violations)
	if violations != 0 {
		t.Fatalf("pipelining sim had %d violations", violations)
	}
}
