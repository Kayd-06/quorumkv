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
			first, _ := c.Storage(id).FirstIndex()
			last, _ := c.Storage(id).LastIndex()
			if last >= first {
				ents, _ := c.Storage(id).Entries(first, last+1)
				logs[id] = ents
			}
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
			if l1[id][i].Index != l2[id][i].Index || l1[id][i].Term != l2[id][i].Term || !bytes.Equal(l1[id][i].Data, l2[id][i].Data) {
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
	cfg.CompactEvery = 0
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}

	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no leader elected: lead=%d err=%v", lead, err)
	}

	other := raft.NodeID(1)
	if other == lead {
		other = 2
	}
	c.Partition([]raft.NodeID{lead, other})

	_ = c.Propose(lead, []byte("minority-cmd"))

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
	cfg.CompactEvery = 0
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}

	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no leader: %v", err)
	}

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
	cfg.CompactEvery = 0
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

	c.Crash(lead)
	other := raft.NodeID(1)
	if other == lead {
		other = 2
	}
	c.Crash(other)

	if err := c.RunTicks(100, false); err != nil {
		t.Fatal(err)
	}
	if err := c.ProposeToLeader([]byte("during-crash")); err != nil {
		t.Fatalf("propose during crash: %v", err)
	}
	if err := c.RunTicks(30, false); err != nil {
		t.Fatal(err)
	}

	if err := c.RestartAll(); err != nil {
		t.Fatal(err)
	}
	st, _ := c.NodeStatus(c.Leader())
	if err := c.WaitAllCommitted(st.CommitIndex, 150); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotCatchUpForLaggingFollower(t *testing.T) {
	cfg := DefaultConfig(505, 3)
	cfg.DropRate = 0
	cfg.DuplicateRate = 0
	cfg.MinDelay = 1
	cfg.MaxDelay = 1
	cfg.CompactEvery = 10
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}

	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no initial leader: %v", err)
	}

	// Isolate one follower so it falls behind past the compaction point.
	var laggard raft.NodeID
	for _, id := range c.Peers() {
		if id != lead {
			laggard = id
			break
		}
	}
	c.Partition([]raft.NodeID{laggard})

	// Commit 30 entries on the majority so leader compacts past index 20.
	for i := range 30 {
		if err := c.Propose(lead, []byte(fmt.Sprintf("kv-%d", i))); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
		if err := c.RunTicks(3, false); err != nil {
			t.Fatal(err)
		}
	}

	leadSt, _ := c.NodeStatus(lead)
	if leadSt.SnapshotIndex < 20 {
		t.Fatalf("expected leader to have compacted >= 20, got SnapshotIndex=%d", leadSt.SnapshotIndex)
	}

	// Heal laggard; leader must catch it up via InstallSnapshot + tail AppendEntries.
	c.HealAll()
	if err := c.WaitAllCommitted(leadSt.CommitIndex, 150); err != nil {
		t.Fatal(err)
	}

	stats := c.Stats()
	if stats.SnapshotsSent == 0 || stats.SnapshotsInstalled == 0 {
		t.Fatalf("expected snapshot catch-up, got SnapshotsSent=%d SnapshotsInstalled=%d",
			stats.SnapshotsSent, stats.SnapshotsInstalled)
	}
	t.Logf("lagging follower %d caught up to index %d via snapshot (sent=%d installed=%d compactions=%d)",
		laggard, leadSt.CommitIndex, stats.SnapshotsSent, stats.SnapshotsInstalled, stats.Compactions)
}

func TestCrashRecoveryOnRealDiskWAL(t *testing.T) {
	cfg := DefaultConfig(606, 3)
	cfg.DropRate = 0.02
	cfg.DuplicateRate = 0.02
	cfg.MinDelay = 0
	cfg.MaxDelay = 2
	cfg.CompactEvery = 10
	cfg.UseDiskWAL = true
	cfg.WALDir = t.TempDir()
	cfg.WALSegmentSize = 512 // Small segments to exercise rotation + deletion
	cfg.WALSync = true

	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no initial leader: %v", err)
	}

	// Propose 25 entries, triggering rotation + compaction on real WAL files.
	for i := range 25 {
		_ = c.ProposeToLeader([]byte(fmt.Sprintf("disk-val-%03d", i)))
		if err := c.RunTicks(4, false); err != nil {
			t.Fatal(err)
		}
	}

	// Crash leader (closes its WAL on disk), keep committing on remaining 2 nodes.
	oldLead := c.Leader()
	c.Crash(oldLead)
	if err := c.RunTicks(60, false); err != nil {
		t.Fatal(err)
	}
	for i := range 15 {
		_ = c.ProposeToLeader([]byte(fmt.Sprintf("after-crash-%03d", i)))
		if err := c.RunTicks(4, false); err != nil {
			t.Fatal(err)
		}
	}

	// Restart crashed node (reopens WAL + snapshot from disk) and verify full convergence.
	if err := c.Restart(oldLead); err != nil {
		t.Fatalf("Restart from disk WAL: %v", err)
	}
	lead = c.Leader()
	if lead == 0 {
		_, lead, err = c.RunUntilLeader(100)
		if err != nil || lead == 0 {
			t.Fatalf("no leader after disk restart: %v", err)
		}
	}
	st, _ := c.NodeStatus(lead)
	if err := c.WaitAllCommitted(st.CommitIndex, 150); err != nil {
		t.Fatal(err)
	}
	stats := c.Stats()
	t.Logf("real-disk WAL crash recovery passed: committed=%d compactions=%d snapshotsInstalled=%d",
		st.CommitIndex, stats.Compactions, stats.SnapshotsInstalled)
}

func TestPreVoteClusterNoDisruption(t *testing.T) {
	run := func(preVote bool) (termBefore, termAfter uint64, leaderChanged bool) {
		cfg := DefaultConfig(404, 3)
		cfg.PreVote = preVote
		cfg.DropRate = 0
		cfg.DuplicateRate = 0
		cfg.MinDelay = 1
		cfg.MaxDelay = 1
		cfg.CompactEvery = 0
		c, err := NewCluster(cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, lead, err := c.RunUntilLeader(100)
		if err != nil || lead == 0 {
			t.Fatalf("no initial leader: %v", err)
		}
		var isolated raft.NodeID
		for _, id := range c.Peers() {
			if id != lead {
				isolated = id
				break
			}
		}
		stBefore, _ := c.NodeStatus(lead)
		termBefore = stBefore.Term

		c.Partition([]raft.NodeID{isolated})
		if err := c.RunTicks(80, false); err != nil {
			t.Fatal(err)
		}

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

	var (
		totalSteps          int
		totalCompactions    int
		totalSnapshotsSent  int
		totalSnapshotsInst  int
		totalUnsyncedLosses int
	)

	for seed := int64(1); seed <= int64(numSeeds); seed++ {
		numNodes := 3
		if seed%2 == 0 {
			numNodes = 5
		}
		cfg := DefaultConfig(seed, numNodes)
		if seed%5 == 0 {
			cfg.PreVote = false
		}
		// Aggressive compaction every 8 entries to stress InstallSnapshot catch-up.
		cfg.CompactEvery = 8

		c, err := NewCluster(cfg)
		if err != nil {
			t.Fatalf("seed=%d NewCluster: %v", seed, err)
		}

		// Phase 1: Fault-injected chaos (partitions, drops, dupes, crashes,
		// unsynced-write losses, compaction) with frequent proposals.
		for step := range 120 {
			if err := c.Step(true); err != nil {
				t.Fatalf("FAIL seed=%d (nodes=%d preVote=%v) during chaos tick=%d: %v",
					seed, numNodes, cfg.PreVote, step, err)
			}
			if step%4 == 0 {
				_ = c.ProposeToLeader([]byte(fmt.Sprintf("s%d-k%d", seed, step)))
			}
		}

		// Phase 2: Heal all partitions, restart crashed nodes, disable drops/unsynced loss,
		// and verify Liveness (leader election + new commit + full convergence).
		c.HealAll()
		if err := c.RestartAll(); err != nil {
			t.Fatalf("seed=%d RestartAll: %v", seed, err)
		}
		c.cfg.DropRate = 0
		c.cfg.DuplicateRate = 0
		c.cfg.LoseUnsyncedProb = 0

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
			if err := c.WaitAllCommitted(targetIdx, 150); err == nil {
				committedFinal = true
				break
			}
		}
		if !committedFinal {
			t.Fatalf("FAIL seed=%d Liveness violated: unable to commit and replicate a final entry after heal", seed)
		}

		st := c.Stats()
		totalSteps += st.Steps
		totalCompactions += st.Compactions
		totalSnapshotsSent += st.SnapshotsSent
		totalSnapshotsInst += st.SnapshotsInstalled
		totalUnsyncedLosses += st.UnsyncedLosses
	}

	if totalCompactions == 0 || totalSnapshotsInst == 0 || totalUnsyncedLosses == 0 {
		t.Fatalf("fault coverage too low: compactions=%d snapshotsInstalled=%d unsyncedLosses=%d",
			totalCompactions, totalSnapshotsInst, totalUnsyncedLosses)
	}

	t.Logf("verified %d seeds (%d Raft steps, %d compactions, %d snapshots sent, %d installed, %d unsynced-write crashes) with 0 invariant violations",
		numSeeds, totalSteps, totalCompactions, totalSnapshotsSent, totalSnapshotsInst, totalUnsyncedLosses)
}

func TestMeasureElectionAndThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping measurement summary in -short mode")
	}

	for _, numNodes := range []int{3, 5} {
		ticks := make([]int, 0, 500)
		for seed := int64(1); seed <= 500; seed++ {
			cfg := DefaultConfig(seed, numNodes)
			cfg.DropRate = 0
			cfg.DuplicateRate = 0
			cfg.MinDelay = 1
			cfg.MaxDelay = 1
			cfg.CompactEvery = 0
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

	cfg := DefaultConfig(9999, 3)
	cfg.DisableInvariantChecks = true
	cfg.DropRate = 0
	cfg.DuplicateRate = 0
	cfg.MinDelay = 0
	cfg.MaxDelay = 0
	cfg.CompactEvery = 0
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, lead, err := c.RunUntilLeader(100)
	if err != nil || lead == 0 {
		t.Fatalf("no leader: %v", err)
	}

	const batchSize = 50
	const batches = 200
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
	cfg.CompactEvery = 0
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
