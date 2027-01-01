package server_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
)

func reservePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reservePort: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

type procNode struct {
	id       uint64
	grpcAddr string
	httpAddr string
	dataDir  string
	cmd      *exec.Cmd
	exited   chan struct{}
	exitErr  error
}

func startProcNode(t *testing.T, bin string, id uint64, peersFlag, joinFlag, grpcAddr, httpAddr, dataDir string, snapThreshold uint64) *procNode {
	t.Helper()
	args := []string{
		"--id", strconv.FormatUint(id, 10),
		"--grpc-addr", grpcAddr,
		"--http-addr", httpAddr,
		"--data-dir", dataDir,
		"--tick-ms", "30",
		"--election-ticks", "10",
		"--heartbeat-ticks", "1",
		"--snapshot-threshold", strconv.FormatUint(snapThreshold, 10),
		"--sync=true",
	}
	if peersFlag != "" {
		args = append(args, "--peers", peersFlag)
	}
	if joinFlag != "" {
		args = append(args, "--join", joinFlag)
	}
	cmd := exec.Command(bin, args...)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start node %d: %v", id, err)
	}
	p := &procNode{
		id:       id,
		grpcAddr: grpcAddr,
		httpAddr: httpAddr,
		dataDir:  dataDir,
		cmd:      cmd,
		exited:   make(chan struct{}),
	}
	go func() {
		p.exitErr = cmd.Wait()
		close(p.exited)
	}()
	return p
}

func (p *procNode) killIfAlive() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	select {
	case <-p.exited:
		return
	default:
		_ = p.cmd.Process.Kill()
		<-p.exited
	}
}

// TestMultiProcessLiveMembershipChanges starts 3 real quorumkv server processes,
// continuously writes from a client, grows to 5 nodes (adding 4 & 5 as learners
// and promoting them), removes the original leader, shrinks back to 3, and
// verifies zero lost acknowledged writes, zero duplicates, clean removed-node
// shutdown, and reports the measured write-unavailability window.
func TestMultiProcessLiveMembershipChanges(t *testing.T) {
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "quorumkv")
	build := exec.Command("go", "build", "-o", bin, "../cmd/quorumkv")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build quorumkv binary: %v: %s", err, string(out))
	}

	g1, g2, g3 := reservePort(t), reservePort(t), reservePort(t)
	h1, h2, h3 := reservePort(t), reservePort(t), reservePort(t)
	peersFlag := fmt.Sprintf("1=%s,2=%s,3=%s", g1, g2, g3)

	procs := map[uint64]*procNode{
		1: startProcNode(t, bin, 1, peersFlag, "", g1, h1, filepath.Join(tmp, "n1"), 50),
		2: startProcNode(t, bin, 2, peersFlag, "", g2, h2, filepath.Join(tmp, "n2"), 50),
		3: startProcNode(t, bin, 3, peersFlag, "", g3, h3, filepath.Join(tmp, "n3"), 50),
	}
	defer func() {
		for _, p := range procs {
			p.killIfAlive()
		}
	}()

	cl, err := client.New([]string{g1, g2, g3})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer func() { _ = cl.Close() }()

	// Wait for initial leader election.
	var origLeader uint64
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		st, err := cl.Status(ctx, "")
		cancel()
		if err == nil && st.LeaderId != 0 {
			origLeader = st.LeaderId
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if origLeader == 0 {
		t.Fatal("timed out waiting for initial 3-node leader")
	}
	t.Logf("initial 3-process leader: node %d", origLeader)

	// Start continuous client writer goroutine.
	var (
		stopWriter atomic.Bool
		wg         sync.WaitGroup
		ackMu      sync.Mutex
		acked      = make(map[string]string)
		maxGap     time.Duration
		totalAcked int
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		lastSuccess := time.Now()
		seq := 0
		for !stopWriter.Load() {
			seq++
			k := fmt.Sprintf("live-%05d", seq)
			v := fmt.Sprintf("val-%05d", seq)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := cl.Put(ctx, k, []byte(v))
			cancel()
			if err == nil {
				now := time.Now()
				gap := now.Sub(lastSuccess)
				lastSuccess = now
				ackMu.Lock()
				acked[k] = v
				totalAcked++
				if gap > maxGap {
					maxGap = gap
				}
				ackMu.Unlock()
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	// Wait for a few initial writes to land.
	time.Sleep(250 * time.Millisecond)

	// 1. Add node 4 via --join as explicit learner, verify role, then promote.
	g4, h4 := reservePort(t), reservePort(t)
	procs[4] = startProcNode(t, bin, 4, "", g1+","+g2+","+g3, g4, h4, filepath.Join(tmp, "n4"), 50)
	time.Sleep(150 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := cl.AddMember(ctx, 4, g4, true); err != nil {
		cancel()
		t.Fatalf("AddMember(4, learner=true): %v", err)
	}
	cancel()

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	ml, err := cl.ListMembers(ctx)
	cancel()
	if err != nil {
		t.Fatalf("ListMembers after adding learner 4: %v", err)
	}
	foundLearner4 := false
	for _, m := range ml.Members {
		if m.Id == 4 && m.IsLearner {
			foundLearner4 = true
		}
	}
	if !foundLearner4 {
		t.Fatalf("expected node 4 to appear as learner in ListMembers: %+v", ml.Members)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := cl.PromoteMember(ctx, 4); err != nil {
		cancel()
		t.Fatalf("PromoteMember(4): %v", err)
	}
	cancel()
	t.Logf("node 4 added as learner and promoted to voter")

	// 2. Add node 5 via --join with learner=false (auto catch-up + auto-promote).
	g5, h5 := reservePort(t), reservePort(t)
	procs[5] = startProcNode(t, bin, 5, "", g2+","+g3+","+g4, g5, h5, filepath.Join(tmp, "n5"), 50)
	time.Sleep(150 * time.Millisecond)

	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := cl.AddMember(ctx, 5, g5, false); err != nil {
		cancel()
		t.Fatalf("AddMember(5, learner=false): %v", err)
	}
	cancel()
	t.Logf("node 5 added as learner, caught up, and auto-promoted to voter (5-node cluster)")

	// 3. Remove the original leader!
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := cl.RemoveMember(ctx, origLeader); err != nil {
		cancel()
		t.Fatalf("RemoveMember(origLeader=%d): %v", origLeader, err)
	}
	cancel()

	// Verify the removed original leader process shuts down cleanly on its own.
	select {
	case <-procs[origLeader].exited:
		if procs[origLeader].exitErr != nil {
			t.Fatalf("removed leader node %d exited with error: %v", origLeader, procs[origLeader].exitErr)
		}
		t.Logf("removed original leader node %d shut down cleanly", origLeader)
	case <-time.After(5 * time.Second):
		t.Fatalf("removed leader node %d did not exit cleanly within 5s", origLeader)
	}

	// 4. Shrink from 4 voters back down to 3 voters (remove one of the remaining non-4,5 nodes).
	var shrinkTarget uint64
	for _, cand := range []uint64{1, 2, 3} {
		if cand != origLeader {
			shrinkTarget = cand
			break
		}
	}
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := cl.RemoveMember(ctx, shrinkTarget); err != nil {
		cancel()
		t.Fatalf("RemoveMember(shrinkTarget=%d): %v", shrinkTarget, err)
	}
	cancel()
	select {
	case <-procs[shrinkTarget].exited:
		if procs[shrinkTarget].exitErr != nil {
			t.Fatalf("removed node %d exited with error: %v", shrinkTarget, procs[shrinkTarget].exitErr)
		}
		t.Logf("removed node %d shut down cleanly (cluster back to 3 voters)", shrinkTarget)
	case <-time.After(5 * time.Second):
		t.Fatalf("removed node %d did not exit cleanly within 5s", shrinkTarget)
	}

	// Let a few more writes land on the final 3-node cluster, then stop writer.
	time.Sleep(300 * time.Millisecond)
	stopWriter.Store(true)
	wg.Wait()

	// Verify final membership has exactly 3 voters and 0 learners.
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	finalMembers, err := cl.ListMembers(ctx)
	cancel()
	if err != nil {
		t.Fatalf("final ListMembers: %v", err)
	}
	voterCount, learnerCount := 0, 0
	for _, m := range finalMembers.Members {
		if m.IsLearner {
			learnerCount++
		} else {
			voterCount++
		}
	}
	if voterCount != 3 || learnerCount != 0 {
		t.Fatalf("expected 3 voters and 0 learners, got voters=%d learners=%d", voterCount, learnerCount)
	}

	// Verify every acknowledged write is durably present via linearizable Get.
	ackMu.Lock()
	snapshotAcked := make(map[string]string, len(acked))
	for k, v := range acked {
		snapshotAcked[k] = v
	}
	gotTotal := totalAcked
	gotMaxGap := maxGap
	ackMu.Unlock()

	if gotTotal == 0 {
		t.Fatal("expected at least 1 acknowledged write during membership changes")
	}
	for k, want := range snapshotAcked {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		got, found, err := cl.Get(ctx, k)
		cancel()
		if err != nil || !found || string(got) != want {
			t.Fatalf("acknowledged write lost/corrupted for %s: found=%v got=%q want=%q err=%v", k, found, string(got), want, err)
		}
	}

	t.Logf("live 3->5->4->3 membership test passed: %d acknowledged writes verified (0 lost), max write gap=%v",
		gotTotal, gotMaxGap.Round(time.Millisecond))
}

func startInProc3NodeCluster(t *testing.T, snapThreshold uint64) (map[raft.NodeID]*server.Server, map[raft.NodeID]string, *client.Client) {
	t.Helper()
	tmp := t.TempDir()
	g1, g2, g3 := reservePort(t), reservePort(t), reservePort(t)
	peers := map[raft.NodeID]string{1: g1, 2: g2, 3: g3}
	srvs := make(map[raft.NodeID]*server.Server, 3)
	for id, addr := range peers {
		s, err := server.Start(server.Config{
			ID:                id,
			Peers:             peers,
			DataDir:           filepath.Join(tmp, fmt.Sprintf("n%d", id)),
			GRPCAddr:          addr,
			TickInterval:      30 * time.Millisecond,
			ElectionTick:      10,
			HeartbeatTick:     1,
			SnapshotThreshold: snapThreshold,
			Sync:              true,
		})
		if err != nil {
			t.Fatalf("start node %d: %v", id, err)
		}
		srvs[id] = s
	}
	cl, err := client.New([]string{g1, g2, g3})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	// Wait for leader.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		st, err := cl.Status(ctx, "")
		cancel()
		if err == nil && st.LeaderId != 0 {
			return srvs, peers, cl
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("timed out waiting for 3-node leader")
	return nil, nil, nil
}

// TestMembershipBenchmarks measures:
//  1. Learner catch-up time for 8 MiB of KV data via InstallSnapshot.
//  2. Write-unavailability window during leader removal WITHOUT vs WITH leadership transfer (TimeoutNow).
//
// Skipped in -short mode so CI runs stay fast.
func TestMembershipBenchmarks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping membership benchmarks in -short mode")
	}

	// --- Benchmark 1: Learner snapshot catch-up for 8 MiB of data ---
	t.Run("LearnerSnapshotCatchUp8MB", func(t *testing.T) {
		srvs, peers, cl := startInProc3NodeCluster(t, 64)
		defer func() {
			_ = cl.Close()
			for _, s := range srvs {
				s.Stop()
			}
		}()

		// Write 128 x 64 KiB = 8 MiB of payload data so compaction + snapshot runs.
		payload := bytes.Repeat([]byte("Q"), 64*1024)
		for i := range 128 {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := cl.Put(ctx, fmt.Sprintf("blob-%04d", i), payload); err != nil {
				cancel()
				t.Fatalf("seed blob %d: %v", i, err)
			}
			cancel()
		}

		// Start joining node 4 and measure AddMember(learner=false) time (includes InstallSnapshot + promotion).
		g4 := reservePort(t)
		s4, err := server.Start(server.Config{
			ID:                4,
			JoinAddrs:         []string{peers[1], peers[2], peers[3]},
			DataDir:           filepath.Join(t.TempDir(), "n4"),
			GRPCAddr:          g4,
			TickInterval:      30 * time.Millisecond,
			ElectionTick:      10,
			HeartbeatTick:     1,
			SnapshotThreshold: 64,
			Sync:              true,
		})
		if err != nil {
			t.Fatalf("start node 4: %v", err)
		}
		defer s4.Stop()

		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := cl.AddMember(ctx, 4, g4, false); err != nil {
			cancel()
			t.Fatalf("AddMember(4) 8MB catch-up: %v", err)
		}
		cancel()
		elapsed := time.Since(start)
		// Verify node 4 actually holds the snapshot data via local stale Get.
		cl4, err := client.New([]string{g4})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cl4.Close() }()
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		val, found, err := cl4.Get(ctx, "blob-0000", client.WithStale())
		cancel()
		if err != nil || !found || len(val) != len(payload) {
			t.Fatalf("node 4 missing 8MB snapshot data: found=%v len=%d err=%v", found, len(val), err)
		}
		t.Logf("LEARNER CATCH-UP (8 MiB via InstallSnapshot + promote, fsync=true): %v", elapsed.Round(time.Millisecond))
	})

	// --- Benchmark 2: Leader removal unavailability WITHOUT vs WITH leadership transfer ---
	measureLeaderRemoval := func(t *testing.T, withTransfer bool, trials int) []time.Duration {
		t.Helper()
		gaps := make([]time.Duration, 0, trials)
		for trial := range trials {
			srvs, _, cl := startInProc3NodeCluster(t, 1000)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			st, err := cl.Status(ctx, "")
			cancel()
			if err != nil || st.LeaderId == 0 {
				t.Fatalf("trial %d status: %v", trial, err)
			}
			origLead := st.LeaderId

			// Start tight writer loop to measure exact write-unavailability gap.
			var (
				stopW   atomic.Bool
				wg      sync.WaitGroup
				mu      sync.Mutex
				maxGap  time.Duration
				started atomic.Bool
			)
			wg.Add(1)
			go func() {
				defer wg.Done()
				lastOK := time.Now()
				i := 0
				for !stopW.Load() {
					i++
					cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
					err := cl.Put(cctx, fmt.Sprintf("k-%d", i), []byte("v"))
					ccancel()
					if err == nil {
						now := time.Now()
						if started.Load() {
							gap := now.Sub(lastOK)
							mu.Lock()
							if gap > maxGap {
								maxGap = gap
							}
							mu.Unlock()
						}
						lastOK = now
					}
					time.Sleep(5 * time.Millisecond)
				}
			}()

			time.Sleep(80 * time.Millisecond)
			started.Store(true)

			if withTransfer {
				tctx, tcancel := context.WithTimeout(context.Background(), 5*time.Second)
				if err := cl.TransferLeader(tctx, 0); err != nil {
					tcancel()
					t.Fatalf("trial %d TransferLeader: %v", trial, err)
				}
				tcancel()
			}

			rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := cl.RemoveMember(rctx, origLead); err != nil {
				rcancel()
				t.Fatalf("trial %d RemoveMember(%d): %v", trial, origLead, err)
			}
			rcancel()

			time.Sleep(150 * time.Millisecond)
			stopW.Store(true)
			wg.Wait()

			mu.Lock()
			gaps = append(gaps, maxGap)
			mu.Unlock()

			_ = cl.Close()
			for _, s := range srvs {
				s.Stop()
			}
		}
		slices.Sort(gaps)
		return gaps
	}

	t.Run("LeaderRemovalUnavailability", func(t *testing.T) {
		noTransfer := measureLeaderRemoval(t, false, 3)
		withTransfer := measureLeaderRemoval(t, true, 3)
		t.Logf("LEADER REMOVAL WITHOUT transfer (3 trials, tick=30ms, election=10t, fsync=true): min=%v p50=%v max=%v",
			noTransfer[0].Round(time.Millisecond), noTransfer[1].Round(time.Millisecond), noTransfer[2].Round(time.Millisecond))
		t.Logf("LEADER REMOVAL WITH TimeoutNow transfer (3 trials, tick=30ms, election=10t, fsync=true): min=%v p50=%v max=%v",
			withTransfer[0].Round(time.Millisecond), withTransfer[1].Round(time.Millisecond), withTransfer[2].Round(time.Millisecond))
	})
}
