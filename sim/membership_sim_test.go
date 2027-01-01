package sim

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/Kayd-06/quorumkv/raft"
)

// TestMembershipChangesManySeeds exercises random live single-server membership
// changes (add learner, promote learner, remove follower, remove current leader,
// leadership transfer) mixed with partitions, message drops/delays/dupes, crashes,
// and periodic log compaction across 1,200+ seeds (100 in -short mode).
// All 5 invariants (Election Safety, Log Matching, Leader Completeness, State
// Machine Safety, and Config Safety / no disjoint majorities) are checked on
// every single Raft step.
func TestMembershipChangesManySeeds(t *testing.T) {
	numSeeds := 1200
	if testing.Short() {
		numSeeds = 100
	}

	var (
		totalSteps      int
		totalConfChg    int
		totalTransfers  int
		totalCompacts   int
		totalSnapsSent  int
		totalSnapsInst  int
	)

	for seed := int64(1); seed <= int64(numSeeds); seed++ {
		cfg := DefaultConfig(seed*7919+13, 3)
		cfg.DropRate = 0.06
		cfg.DuplicateRate = 0.03
		cfg.MaxDelay = 3
		cfg.PartitionProb = 0.04
		cfg.HealProb = 0.15
		cfg.CrashProb = 0.015
		cfg.RestartProb = 0.10
		cfg.LoseUnsyncedProb = 0.02
		cfg.CompactEvery = 8
		cfg.PreVote = true

		c, err := NewCluster(cfg)
		if err != nil {
			t.Fatalf("seed %d: NewCluster: %v", seed, err)
		}

		rng := rand.New(rand.NewSource(seed*31 + 7))
		nextNodeID := raft.NodeID(4)
		proposed := 0

		for tick := 0; tick < 180; tick++ {
			if err := c.Step(true); err != nil {
				_ = c.Close()
				t.Fatalf("seed %d tick %d: %v", seed, tick, err)
			}

			lead := c.Leader()
			if lead == 0 {
				continue
			}

			// Normal client write proposals.
			if tick%6 == 0 {
				proposed++
				_ = c.Propose(lead, []byte(fmt.Sprintf("s%d-cmd-%d", seed, proposed)))
			}

			// Periodic random membership change or leadership transfer.
			if tick%18 == 9 {
				st, ok := c.NodeStatus(lead)
				if !ok {
					continue
				}
				cs := st.ConfState
				action := rng.Intn(5)
				switch action {
				case 0: // Add a new learner (up to 6 total active members).
					if len(cs.Voters)+len(cs.Learners) < 6 && nextNodeID <= 8 {
						newID := nextNodeID
						if err := c.AddJoiningNode(newID); err == nil {
							if err := c.ProposeConfChange(lead, raft.ConfChange{
								Type:   raft.ConfChangeAddLearner,
								NodeID: newID,
							}); err == nil {
								nextNodeID++
							}
						}
					}
				case 1: // Promote an existing learner to voter.
					if len(cs.Learners) > 0 {
						target := cs.Learners[rng.Intn(len(cs.Learners))]
						_ = c.ProposeConfChange(lead, raft.ConfChange{
							Type:   raft.ConfChangeAddNode,
							NodeID: target,
						})
					}
				case 2: // Remove a follower (keep at least 3 voters so fault injection stays viable).
					if len(cs.Voters) > 3 {
						var followers []raft.NodeID
						for _, v := range cs.Voters {
							if v != lead {
								followers = append(followers, v)
							}
						}
						if len(followers) > 0 {
							target := followers[rng.Intn(len(followers))]
							_ = c.ProposeConfChange(lead, raft.ConfChange{
								Type:   raft.ConfChangeRemoveNode,
								NodeID: target,
							})
						}
					}
				case 3: // Remove the current leader itself (keep >= 3 voters remaining).
					if len(cs.Voters) > 3 {
						_ = c.ProposeConfChange(lead, raft.ConfChange{
							Type:   raft.ConfChangeRemoveNode,
							NodeID: lead,
						})
					}
				case 4: // Leadership transfer (TimeoutNow).
					if len(cs.Voters) >= 2 {
						_ = c.TransferLeader(lead, 0)
					}
				}
			}
		}

		// Heal all partitions, restart all crashed non-removed nodes, and verify liveness.
		c.HealAll()
		if err := c.RestartAll(); err != nil {
			_ = c.Close()
			t.Fatalf("seed %d: RestartAll: %v", seed, err)
		}
		converged := false
		var lastErr error
		for attempt := range 5 {
			_, lead, err := c.RunUntilLeader(120)
			if err != nil {
				lastErr = err
				continue
			}
			if err := c.Propose(lead, []byte(fmt.Sprintf("s%d-final-%d", seed, attempt))); err != nil {
				lastErr = err
				_ = c.RunTicks(15, false)
				continue
			}
			st, _ := c.NodeStatus(lead)
			if err := c.WaitAllCommitted(st.LastIndex, 120); err == nil {
				converged = true
				break
			} else {
				lastErr = err
			}
		}
		if !converged {
			for _, pid := range c.Peers() {
				pst, ok := c.NodeStatus(pid)
				t.Logf("  node %d ok=%v removed=%v role=%v term=%d lead=%d commit=%d applied=%d last=%d snap=%d voters=%v learners=%v",
					pid, ok, c.Removed(pid), pst.Role, pst.Term, pst.Lead, pst.CommitIndex, pst.LastApplied, pst.LastIndex, pst.SnapshotIndex, pst.ConfState.Voters, pst.ConfState.Learners)
			}
			_ = c.Close()
			t.Fatalf("seed %d: convergence failed: %v", seed, lastErr)
		}

		stats := c.Stats()
		totalSteps += stats.Steps
		totalConfChg += stats.ConfChanges
		totalTransfers += stats.LeaderTransfers
		totalCompacts += stats.Compactions
		totalSnapsSent += stats.SnapshotsSent
		totalSnapsInst += stats.SnapshotsInstalled
		_ = c.Close()
	}

	t.Logf("membership sim: %d seeds, %d Raft steps, %d conf changes, %d leader transfers, %d compactions, %d snaps sent, %d snaps installed, 0 invariant violations",
		numSeeds, totalSteps, totalConfChg, totalTransfers, totalCompacts, totalSnapsSent, totalSnapsInst)
}
