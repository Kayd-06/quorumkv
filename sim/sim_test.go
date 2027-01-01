package sim

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/raft"
)

func TestDeterminism(t *testing.T) {
	run := func(seed int64) (Stats, map[raft.NodeID][]raft.Entry) {
		c, err := NewCluster(DefaultConfig(seed, 5))
		if err != nil {
			t.Fatal(err)
		}
		for i := range 200 {
			if err := c.Step(true); err != nil {
				t.Fatalf("seed %d step %d: %v", seed, i, err)
			}
			if i%10 == 0 {
				_ = c.ProposeToLeader([]byte(fmt.Sprintf("cmd-%d", i)))
			}
		}
		logs := make(map[raft.NodeID][]raft.Entry)
		for _, id := range c.Peers() {
			logs[id] = c.Storage(id).AllEntries()
		}
		return c.Stats(), logs
	}

	s1, l1 := run(42)
	s2, l2 := run(42)
	if s1 != s2 {
		t.Fatalf("non-deterministic stats: %+v vs %+v", s1, s2)
	}
	for id := range l1 {
		if len(l1[id]) != len(l2[id]) {
			t.Fatalf("non-deterministic log len for node %d: %d vs %d", id, len(l1[id]), len(l2[id]))
		}
		for i := range l1[id] {
			if l1[id][i].Term != l2[id][i].Term || !bytes.Equal(l1[id][i].Data, l2[id][i].Data) {
				t.Fatalf("non-deterministic entry %d on node %d", i, id)
			}
		}
	}
}

func TestPartitionAndHeal(t *testing.T) {
	cfg := DefaultConfig(101, 5)
	cfg.DropRate = 0
	cfg.DuplicateRate = 0
	cfg.MaxDelay = 1
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}

	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no leader elected: lead=%d err=%v", lead, err)
	}

	// Isolate the leader in a minority partition of size 2.
	other := raft.NodeID(1)
	if other == lead {
		other = 2
	}
	c.Partition([]raft.NodeID{lead, other})

	// Propose to the old minority leader; it must NOT commit.
	_ = c.Propose(lead, []byte("minority-cmd"))

	// Let the majority elect a new leader and commit commands.
	if err := c.RunTicks(80, false); err != nil {
		t.Fatal(err)
	}
	newLead := c.Leader()
	if newLead == 0 || newLead == lead {
		t.Fatalf("majority did not elect a new leader: old=%d new=%d", lead, newLead)
	}
	if err := c.Propose(newLead, []byte("majority-cmd-1")); err != nil {
		t.Fatalf("propose to majority leader: %v", err)
	}
	if err := c.RunTicks(30, false); err != nil {
		t.Fatal(err)
	}

	// Heal partition and verify full cluster convergence.
	c.HealAll()
	st, _ := c.NodeStatus(newLead)
	if err := c.WaitAllCommitted(st.CommitIndex, 100); err != nil {
		t.Fatal(err)
	}
}

func TestAsymmetricPartition(t *testing.T) {
	cfg := DefaultConfig(202, 3)
	cfg.DropRate = 0
	cfg.DuplicateRate = 0
	cfg.MaxDelay = 1
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}

	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no leader: %v", err)
	}

	// Block only outbound traffic from leader to one follower (asymmetric).
	target := raft.NodeID(1)
	if target == lead {
		target = 2
	}
	c.BlockLink(lead, target)

	for i := range 5 {
		if err := c.ProposeToLeader([]byte(fmt.Sprintf("asym-%d", i))); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
		if err := c.RunTicks(5, false); err != nil {
			t.Fatal(err)
		}
	}

	c.HealAll()
	st, _ := c.NodeStatus(c.Leader())
	if err := c.WaitAllCommitted(st.CommitIndex, 100); err != nil {
		t.Fatal(err)
	}
}

func TestCrashAndRestart(t *testing.T) {
	cfg := DefaultConfig(303, 5)
	cfg.DropRate = 0.02
	cfg.MaxDelay = 2
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}

	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no initial leader: %v", err)
	}
	if err := c.Propose(lead, []byte("before-crash")); err != nil {
		t.Fatal(err)
	}
	if err := c.RunTicks(20, false); err != nil {
		t.Fatal(err)
	}

	// Crash the leader and one follower.
	c.Crash(lead)
	other := raft.NodeID(1)
	if other == lead {
		other = 2
	}
	c.Crash(other)

	// Remaining 3 nodes must elect a new leader and commit.
	if err := c.RunTicks(100, false); err != nil {
		t.Fatal(err)
	}
	if err := c.ProposeToLeader([]byte("during-crash")); err != nil {
		t.Fatalf("propose during crash: %v", err)
	}
	if err := c.RunTicks(30, false); err != nil {
		t.Fatal(err)
	}

	// Restart both crashed nodes and confirm catch-up.
	if err := c.RestartAll(); err != nil {
		t.Fatal(err)
	}
	st, _ := c.NodeStatus(c.Leader())
	if err := c.WaitAllCommitted(st.CommitIndex, 150); err != nil {
		t.Fatal(err)
	}
}

func TestPreVoteClusterNoDisruption(t *testing.T) {
	run := func(preVote bool) (termBefore, termAfter uint64, leaderChanged bool) {
		cfg := DefaultConfig(404, 3)
		cfg.PreVote = preVote
		cfg.DropRate = 0
		cfg.DuplicateRate = 0
		cfg.MinDelay = 1
		cfg.MaxDelay = 1
		c, err := NewCluster(cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, lead, err := c.RunUntilLeader(100)
		if err != nil || lead == 0 {
			t.Fatalf("no initial leader: %v", err)
		}
		// Pick a follower to isolate.
		var isolated raft.NodeID
		for _, id := range c.Peers() {
			if id != lead {
				isolated = id
				break
			}
		}
		stBefore, _ := c.NodeStatus(lead)
		termBefore = stBefore.Term

		// Partition the follower and let it time out repeatedly.
		c.Partition([]raft.NodeID{isolated})
		if err := c.RunTicks(80, false); err != nil {
			t.Fatal(err)
		}

		// Rejoin the isolated follower.
		c.HealAll()
		if err := c.RunTicks(40, false); err != nil {
			t.Fatal(err)
		}
		stAfter, _ := c.NodeStatus(lead)
		termAfter = stAfter.Term
		leaderChanged = c.Leader() != lead
		return termBefore, termAfter, leaderChanged
	}

	tb, ta, changed := run(true)
	if ta != tb || changed {
		t.Fatalf("PreVote=true: partitioned follower disrupted cluster (term %d -> %d, leaderChanged=%v)", tb, ta, changed)
	}

	tbOff, taOff, _ := run(false)
	if taOff <= tbOff {
		t.Fatalf("PreVote=false: expected partitioned follower to bump term, got %d -> %d", tbOff, taOff)
	}
}

func TestSafetyAndLivenessManySeeds(t *testing.T) {
	numSeeds := 1200
	if testing.Short() {
		numSeeds = 100
	}

	totalSteps := 0
	for seed := int64(1); seed <= int64(numSeeds); seed++ {
		numNodes := 3
		if seed%2 == 0 {
			numNodes = 5
		}
		cfg := DefaultConfig(seed, numNodes)
		// Test both PreVote=true (majority of seeds) and PreVote=false (20% of seeds).
		if seed%5 == 0 {
			cfg.PreVote = false
		}

		c, err := NewCluster(cfg)
		if err != nil {
			t.Fatalf("seed=%d NewCluster: %v", seed, err)
		}

		// Phase 1: Fault-injected chaos with proposals.
		for step := range 120 {
			if err := c.Step(true); err != nil {
				t.Fatalf("FAIL seed=%d (nodes=%d preVote=%v) during chaos tick=%d: %v",
					seed, numNodes, cfg.PreVote, step, err)
			}
			if step%8 == 0 {
				_ = c.ProposeToLeader([]byte(fmt.Sprintf("s%d-k%d", seed, step)))
			}
		}

		// Phase 2: Heal all partitions, restart crashed nodes, disable drops,
		// and verify Liveness (leader election + new commit + full convergence).
		c.HealAll()
		if err := c.RestartAll(); err != nil {
			t.Fatalf("seed=%d RestartAll: %v", seed, err)
		}
		c.cfg.DropRate = 0
		c.cfg.DuplicateRate = 0

		// Allow any stale partitioned leaders to discover higher terms and step down.
		if err := c.RunTicks(3*cfg.ElectionTick, false); err != nil {
			t.Fatalf("FAIL seed=%d during heal stabilization: %v", seed, err)
		}

		committedFinal := false
		for attempt := range 3 {
			_, lead, err := c.RunUntilLeader(100)
			if err != nil {
				t.Fatalf("FAIL seed=%d during heal election: %v", seed, err)
			}
			if lead == 0 {
				t.Fatalf("FAIL seed=%d Liveness violated: no leader elected after heal", seed)
			}
			payload := []byte(fmt.Sprintf("final-%d-%d", seed, attempt))
			if err := c.Propose(lead, payload); err != nil {
				continue
			}
			st, _ := c.NodeStatus(lead)
			targetIdx := st.LastIndex
			if err := c.WaitAllCommitted(targetIdx, 100); err == nil {
				committedFinal = true
				break
			}
		}
		if !committedFinal {
			t.Fatalf("FAIL seed=%d Liveness violated: unable to commit and replicate a final entry after heal", seed)
		}

		totalSteps += c.Stats().Steps
	}

	t.Logf("verified %d seeds (%d total Raft steps) with 0 invariant violations", numSeeds, totalSteps)
}

func TestMeasureElectionAndThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping measurement summary in -short mode")
	}

	// 1. Election time distribution across 500 seeds for 3-node and 5-node clusters.
	for _, numNodes := range []int{3, 5} {
		ticks := make([]int, 0, 500)
		for seed := int64(1); seed <= 500; seed++ {
			cfg := DefaultConfig(seed, numNodes)
			cfg.DropRate = 0
			cfg.DuplicateRate = 0
			cfg.MinDelay = 1
			cfg.MaxDelay = 1
			c, err := NewCluster(cfg)
			if err != nil {
				t.Fatal(err)
			}
			elapsed, lead, err := c.RunUntilLeader(200)
			if err != nil || lead == 0 {
				t.Fatalf("nodes=%d seed=%d failed election: %v", numNodes, seed, err)
			}
			ticks = append(ticks, elapsed)
		}
		slices.Sort(ticks)
		p50 := ticks[len(ticks)*50/100]
		p95 := ticks[len(ticks)*95/100]
		p99 := ticks[len(ticks)*99/100]
		maxV := ticks[len(ticks)-1]
		t.Logf("election ticks (%d-node, 500 seeds, ElectionTick=10, PreVote=true, 1-tick RTT): p50=%d p95=%d p99=%d max=%d",
			numNodes, p50, p95, p99, maxV)
	}

	// 2. Committed-entry throughput in the 3-node in-memory simulator (no faults).
	cfg := DefaultConfig(9999, 3)
	cfg.DisableInvariantChecks = true
	cfg.DropRate = 0
	cfg.DuplicateRate = 0
	cfg.MinDelay = 0
	cfg.MaxDelay = 0
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no leader: %v", err)
	}

	const batchSize = 50
	const batches = 200 // 10,000 entries
	payload := []byte("put:key=value")
	start := time.Now()
	for range batches {
		for range batchSize {
			if err := c.Propose(lead, payload); err != nil {
				t.Fatalf("Propose: %v", err)
			}
		}
		if err := c.Step(false); err != nil {
			t.Fatalf("Step: %v", err)
		}
	}
	st, _ := c.NodeStatus(lead)
	if err := c.WaitAllCommitted(st.LastIndex, 50); err != nil {
		t.Fatal(err)
	}
	dur := time.Since(start)
	totalCommitted := batchSize * batches
	rate := float64(totalCommitted) / dur.Seconds()
	t.Logf("in-memory 3-node sim throughput: %d committed entries in %v (%.0f entries/sec)", totalCommitted, dur.Round(time.Millisecond), rate)
}

func BenchmarkSimCommitThroughput(b *testing.B) {
	cfg := DefaultConfig(777, 3)
	cfg.DisableInvariantChecks = true
	cfg.DropRate = 0
	cfg.DuplicateRate = 0
	cfg.MinDelay = 0
	cfg.MaxDelay = 0
	c, err := NewCluster(cfg)
	if err != nil {
		b.Fatal(err)
	}
	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		b.Fatalf("no leader: %v", err)
	}
	payload := []byte("benchmark-entry")

	b.ResetTimer()
	for range b.N {
		if err := c.Propose(lead, payload); err != nil {
			b.Fatal(err)
		}
		if err := c.Step(false); err != nil {
			b.Fatal(err)
		}
	}
}
