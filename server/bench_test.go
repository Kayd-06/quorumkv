package server_test

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
)

func startLocalCluster(t *testing.T, leaseRead, syncWAL bool) ([]*server.Server, []string, func()) {
	t.Helper()
	ports := []int{freePort(t), freePort(t), freePort(t)}
	addrs := []string{
		fmt.Sprintf("127.0.0.1:%d", ports[0]),
		fmt.Sprintf("127.0.0.1:%d", ports[1]),
		fmt.Sprintf("127.0.0.1:%d", ports[2]),
	}
	peers := map[raft.NodeID]string{1: addrs[0], 2: addrs[1], 3: addrs[2]}
	baseDir := t.TempDir()

	srvs := make([]*server.Server, 3)
	for i := range 3 {
		srv, err := server.Start(server.Config{
			ID:                raft.NodeID(i + 1),
			Peers:             peers,
			DataDir:           filepath.Join(baseDir, fmt.Sprintf("n%d", i+1)),
			GRPCAddr:          addrs[i],
			TickInterval:      30 * time.Millisecond,
			ElectionTick:      10,
			HeartbeatTick:     1,
			SnapshotThreshold: 0,
			EnableLeaseRead:   leaseRead,
			Sync:              syncWAL,
		})
		if err != nil {
			t.Fatalf("start node %d: %v", i+1, err)
		}
		srvs[i] = srv
	}
	cleanup := func() {
		for _, s := range srvs {
			if s != nil {
				s.Stop()
			}
		}
	}
	return srvs, addrs, cleanup
}

func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := len(sorted) * p / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// TestClusterBenchmarks measures real 3-node localhost cluster performance
// with fsync enabled: Put throughput/latency at concurrency 1/8/32, ReadIndex
// vs leader-lease reads, and leader failover time over 5 trials.
func TestClusterBenchmarks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster benchmarks in -short mode")
	}

	// 1. Put throughput and p50/p99 latency with fsync=true (ReadIndex cluster).
	_, addrs, cleanup := startLocalCluster(t, false, true)
	defer cleanup()

	cl, err := client.New(addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()
	waitForLeader(t, cl, addrs, 5*time.Second)

	payload := []byte("value-payload-128bytes-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")

	for _, conc := range []int{1, 8, 32} {
		const opsPerWorker = 100
		totalOps := conc * opsPerWorker
		latencies := make([]time.Duration, totalOps)
		var wg sync.WaitGroup
		start := time.Now()
		for w := range conc {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				wc, err := client.New(addrs)
				if err != nil {
					t.Errorf("client.New: %v", err)
					return
				}
				defer func() { _ = wc.Close() }()
				for i := range opsPerWorker {
					opStart := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					err := wc.Put(ctx, fmt.Sprintf("bench-%d-%d", wid, i), payload)
					cancel()
					if err != nil {
						t.Errorf("Put: %v", err)
						return
					}
					latencies[wid*opsPerWorker+i] = time.Since(opStart)
				}
			}(w)
		}
		wg.Wait()
		dur := time.Since(start)
		slices.Sort(latencies)
		tps := float64(totalOps) / dur.Seconds()
		t.Logf("PUT (3-node fsync=true, conc=%2d, ops=%4d): %.0f ops/sec | p50=%v p99=%v",
			conc, totalOps, tps, percentile(latencies, 50).Round(time.Microsecond), percentile(latencies, 99).Round(time.Microsecond))
	}

	// 2. ReadIndex throughput & latency (conc=8, 1600 reads).
	measureReads := func(label string, targetAddrs []string) {
		const conc = 8
		const opsPerWorker = 200
		totalOps := conc * opsPerWorker
		latencies := make([]time.Duration, totalOps)
		var wg sync.WaitGroup
		start := time.Now()
		for w := range conc {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				wc, err := client.New(targetAddrs)
				if err != nil {
					t.Errorf("client.New: %v", err)
					return
				}
				defer func() { _ = wc.Close() }()
				for i := range opsPerWorker {
					opStart := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, _, err := wc.Get(ctx, "bench-0-0")
					cancel()
					if err != nil {
						t.Errorf("Get: %v", err)
						return
					}
					latencies[wid*opsPerWorker+i] = time.Since(opStart)
				}
			}(w)
		}
		wg.Wait()
		dur := time.Since(start)
		slices.Sort(latencies)
		tps := float64(totalOps) / dur.Seconds()
		t.Logf("GET %s (3-node, conc=%d, ops=%d): %.0f ops/sec | p50=%v p99=%v",
			label, conc, totalOps, tps, percentile(latencies, 50).Round(time.Microsecond), percentile(latencies, 99).Round(time.Microsecond))
	}

	measureReads("ReadIndex", addrs)

	// 3. Leader-lease read throughput & latency on a lease-enabled 3-node cluster.
	_, leaseAddrs, leaseCleanup := startLocalCluster(t, true, true)
	defer leaseCleanup()
	lcl, err := client.New(leaseAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lcl.Close() }()
	waitForLeader(t, lcl, leaseAddrs, 5*time.Second)
	ctxInit, cancelInit := context.WithTimeout(context.Background(), 5*time.Second)
	if err := lcl.Put(ctxInit, "bench-0-0", payload); err != nil {
		t.Fatal(err)
	}
	cancelInit()
	// Allow one heartbeat RTT so lease ack timestamps are warm.
	time.Sleep(80 * time.Millisecond)
	measureReads("LeaderLease", leaseAddrs)

	// 4. Failover time: stop leader -> first successful write, measured over 5 trials.
	const trials = 5
	failoverDurs := make([]time.Duration, 0, trials)
	for trial := range trials {
		srvs, fAddrs, fCleanup := startLocalCluster(t, false, true)
		fcl, err := client.New(fAddrs)
		if err != nil {
			fCleanup()
			t.Fatal(err)
		}
		leadID, _ := waitForLeader(t, fcl, fAddrs, 5*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := fcl.Put(ctx, "pre-kill", []byte("1")); err != nil {
			cancel()
			_ = fcl.Close()
			fCleanup()
			t.Fatalf("trial %d pre-kill put: %v", trial, err)
		}
		cancel()

		killIdx := int(leadID - 1)
		killStart := time.Now()
		srvs[killIdx].Stop()
		srvs[killIdx] = nil

		ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
		if err := fcl.Put(ctx2, "post-kill", []byte("2")); err != nil {
			cancel2()
			_ = fcl.Close()
			fCleanup()
			t.Fatalf("trial %d post-kill put: %v", trial, err)
		}
		failoverDur := time.Since(killStart)
		cancel2()
		failoverDurs = append(failoverDurs, failoverDur)
		_ = fcl.Close()
		fCleanup()
	}
	slices.Sort(failoverDurs)
	t.Logf("FAILOVER (3-node fsync=true, tick=30ms, election=10t, %d trials): min=%v p50=%v max=%v",
		trials,
		failoverDurs[0].Round(time.Millisecond),
		failoverDurs[len(failoverDurs)/2].Round(time.Millisecond),
		failoverDurs[len(failoverDurs)-1].Round(time.Millisecond),
	)
}
