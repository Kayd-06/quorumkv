package jepsen

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
)

func measurePutLatency(t *testing.T, cli *client.Client, prefix string, n int) (p50, p99, maxLat time.Duration) {
	t.Helper()
	lats := make([]time.Duration, n)
	for i := range n {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		start := time.Now()
		err := cli.Put(ctx, fmt.Sprintf("%s-%d", prefix, i), []byte("slow-follower-payload"))
		lats[i] = time.Since(start)
		cancel()
		if err != nil {
			t.Fatalf("put %s-%d failed: %v", prefix, i, err)
		}
	}
	slices.Sort(lats)
	return lats[len(lats)/2], lats[int(float64(len(lats)-1)*0.99)], lats[len(lats)-1]
}

// TestSlowFollowerDoesNotStallCommits injects 200ms per-link delay (400ms RTT)
// to one follower in a real 3-process cluster and verifies that commits proceed
// on the healthy 2-of-3 quorum without stalling on the slow follower.
func TestSlowFollowerDoesNotStallCommits(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process slow-follower test in -short mode")
	}

	tmpDir := t.TempDir()
	binPath, err := BuildBinary(repoRoot(t), tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	cluster, err := StartCluster(binPath, tmpDir, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Stop()

	leaderID, err := cluster.WaitLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	cli, err := client.New(cluster.DirectAddrs())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cli.Close() }()

	// Warm up leader and measure baseline commit latency.
	baseP50, baseP99, baseMax := measurePutLatency(t, cli, "base", 60)

	// Pick one follower and inject 200ms one-way (400ms RTT) delay on its links with the leader.
	var slowID uint64
	for _, id := range cluster.NodeIDs {
		if id != leaderID {
			slowID = id
			break
		}
	}
	const injectedDelay = 200 * time.Millisecond
	cluster.Proxy.SetLink(leaderID, slowID, false, injectedDelay)
	cluster.Proxy.SetLink(slowID, leaderID, false, injectedDelay)
	defer cluster.Proxy.Heal()

	slowP50, slowP99, slowMax := measurePutLatency(t, cli, "slow", 60)

	t.Logf("slow-follower commit latency (3-node, injected=%v one-way / %v RTT on node %d): baseline p50=%v p99=%v max=%v | with-slow-follower p50=%v p99=%v max=%v",
		injectedDelay, 2*injectedDelay, slowID,
		baseP50.Round(time.Microsecond), baseP99.Round(time.Microsecond), baseMax.Round(time.Microsecond),
		slowP50.Round(time.Microsecond), slowP99.Round(time.Microsecond), slowMax.Round(time.Microsecond))

	// Commits must stay well below the 200ms one-way / 400ms RTT delay of the slow follower.
	if slowP50 >= injectedDelay/2 {
		t.Fatalf("slow follower stalled commits: p50=%v >= %v", slowP50, injectedDelay/2)
	}
	if slowP99 >= injectedDelay {
		t.Fatalf("slow follower stalled tail commits: p99=%v >= %v", slowP99, injectedDelay)
	}

	// Heal and confirm the slow follower catches up cleanly.
	cluster.Proxy.Heal()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		st, err := cli.Status(ctx, cluster.Nodes[slowID].GRPCAddr)
		lSt, lErr := cli.Status(ctx, cluster.Nodes[leaderID].GRPCAddr)
		cancel()
		if err == nil && lErr == nil && st.LastApplied >= lSt.CommitIndex {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("slow follower node %d did not catch up after healing", slowID)
}
