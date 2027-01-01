package sim

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/Kayd-06/quorumkv/raft"
)

// runMembershipSeed replays one seed of the membership-change simulation and
// returns the first invariant violation, if any.
func runMembershipSeed(seed int64) error {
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
		return err
	}
	defer c.Close()

	rng := rand.New(rand.NewSource(seed*31 + 7))
	nextNodeID := raft.NodeID(4)
	proposed := 0

	for tick := 0; tick < 180; tick++ {
		if err := c.Step(true); err != nil {
			return fmt.Errorf("seed %d tick %d: %w", seed, tick, err)
		}
		lead := c.Leader()
		if lead == 0 {
			continue
		}
		if tick%6 == 0 {
			proposed++
			_ = c.Propose(lead, []byte(fmt.Sprintf("s%d-cmd-%d", seed, proposed)))
		}
		if tick%18 == 9 {
			st, ok := c.NodeStatus(lead)
			if !ok {
				continue
			}
			cs := st.ConfState
			switch rng.Intn(5) {
			case 0:
				if len(cs.Voters)+len(cs.Learners) < 6 && nextNodeID <= 8 {
					newID := nextNodeID
					if err := c.AddJoiningNode(newID); err == nil {
						if err := c.ProposeConfChange(lead, raft.ConfChange{Type: raft.ConfChangeAddLearner, NodeID: newID}); err == nil {
							nextNodeID++
						}
					}
				}
			case 1:
				if len(cs.Learners) > 0 {
					target := cs.Learners[rng.Intn(len(cs.Learners))]
					_ = c.ProposeConfChange(lead, raft.ConfChange{Type: raft.ConfChangeAddNode, NodeID: target})
				}
			case 2:
				if len(cs.Voters) > 3 {
					var followers []raft.NodeID
					for _, v := range cs.Voters {
						if v != lead {
							followers = append(followers, v)
						}
					}
					if len(followers) > 0 {
						target := followers[rng.Intn(len(followers))]
						_ = c.ProposeConfChange(lead, raft.ConfChange{Type: raft.ConfChangeRemoveNode, NodeID: target})
					}
				}
			case 3:
				if len(cs.Voters) > 3 {
					_ = c.ProposeConfChange(lead, raft.ConfChange{Type: raft.ConfChangeRemoveNode, NodeID: lead})
				}
			case 4:
				if len(cs.Voters) >= 2 {
					_ = c.TransferLeader(lead, 0)
				}
			}
		}
	}
	return nil
}

// TestMembershipRegressionSeed1097 replays the seed that failed in CI on PR #4.
// Node 2 had locally compacted past its committed ConfChange entries (snapshot
// config [2 3 4]) and then truncated a conflicting suffix from a new leader.
// Recomputing membership started from the cached bootstrap config [1 2 3],
// producing a voter set whose majority was disjoint from [2 3 4].
func TestMembershipRegressionSeed1097(t *testing.T) {
	if err := runMembershipSeed(1097); err != nil {
		t.Fatal(err)
	}
}
