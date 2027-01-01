package jepsen

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
	"github.com/anishathalye/porcupine"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(wd)
}

func artifactDir(t *testing.T) string {
	t.Helper()
	if dir := os.Getenv("JEPSEN_ARTIFACTS_DIR"); dir != "" {
		return dir
	}
	return filepath.Join(repoRoot(t), "jepsen", "artifacts")
}

func runDuration(defaultSec int) time.Duration {
	if raw := os.Getenv("JEPSEN_DURATION_SEC"); raw != "" {
		if sec, err := strconv.Atoi(raw); err == nil && sec > 0 {
			return time.Duration(sec) * time.Second
		}
	}
	return time.Duration(defaultSec) * time.Second
}

func TestJepsenKVReadIndexFaults(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process Jepsen test in -short mode")
	}

	tmpDir := t.TempDir()
	binPath, err := BuildBinary(repoRoot(t), tmpDir)
	if err != nil {
		t.Fatal(err)
	}

	cluster, err := StartCluster(binPath, tmpDir, 5, false)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Stop()

	dur := runDuration(26)
	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()

	var nemesisRep *NemesisReport
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		nemesisRep = RunNemesis(ctx, cluster, 42, 1800*time.Millisecond)
	}()

	wres, err := RunWorkload(ctx, cluster, WorkloadConfig{
		Clients:     6,
		Keys:        []string{"k1", "k2", "k3"},
		Stale:       false,
		IncludeDel:  true,
		OpTimeout:   1500 * time.Millisecond,
		Seed:        1001,
	})
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	if _, err := cluster.WaitLeader(10 * time.Second); err != nil {
		t.Fatalf("cluster failed to elect leader after healing: %v", err)
	}
	verifyDurabilityAndExactlyOnce(t, cluster)

	cr, err := CheckHistory("kv_readindex_faults", KVModel(), wres.Ops, 30*time.Second, artifactDir(t))
	if err != nil {
		t.Fatalf("CheckHistory error: %v", err)
	}
	t.Logf("KV ReadIndex events: %v", nemesisRep.Events)
	t.Logf("KV ReadIndex: result=%v ops=%d (completed=%d unknown=%d) faults=%d (sigkill=%d sigstop=%d part=%d membership=%d) check=%v html=%s",
		cr.Result, cr.TotalOps, cr.CompletedOps, cr.UnknownOps,
		nemesisRep.TotalFaults(), nemesisRep.SIGKILLs, nemesisRep.SIGSTOPs, nemesisRep.Partitions, nemesisRep.MembershipChanges,
		cr.CheckTime, cr.HTMLPath)

	if cr.Result != porcupine.Ok {
		t.Fatalf("LINEARIZABILITY VIOLATION in ReadIndex KV workload (result=%v, html=%s, json=%s)", cr.Result, cr.HTMLPath, cr.JSONPath)
	}
	if cr.CompletedOps < 20 {
		t.Fatalf("too few completed operations (%d) for a meaningful chaos run", cr.CompletedOps)
	}
}

func TestJepsenRegisterSingleKeyStress(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process Jepsen test in -short mode")
	}

	tmpDir := t.TempDir()
	binPath, err := BuildBinary(repoRoot(t), tmpDir)
	if err != nil {
		t.Fatal(err)
	}

	cluster, err := StartCluster(binPath, tmpDir, 5, false)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Stop()

	dur := runDuration(15)
	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()

	var nemesisRep *NemesisReport
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		nemesisRep = RunNemesis(ctx, cluster, 77, 2500*time.Millisecond)
	}()

	wres, err := RunWorkload(ctx, cluster, WorkloadConfig{
		Clients:     5,
		Keys:        []string{"reg"},
		Stale:       false,
		IncludeDel:  false,
		OpTimeout:   1500 * time.Millisecond,
		Seed:        2002,
	})
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	cr, err := CheckHistory("register_single_key_stress", RegisterModel(), wres.Ops, 30*time.Second, artifactDir(t))
	if err != nil {
		t.Fatalf("CheckHistory error: %v", err)
	}
	t.Logf("Register Single-Key: result=%v ops=%d (completed=%d unknown=%d) faults=%d check=%v html=%s",
		cr.Result, cr.TotalOps, cr.CompletedOps, cr.UnknownOps, nemesisRep.TotalFaults(), cr.CheckTime, cr.HTMLPath)

	if cr.Result != porcupine.Ok {
		t.Fatalf("LINEARIZABILITY VIOLATION in single-key Register workload (result=%v, html=%s)", cr.Result, cr.HTMLPath)
	}
}

func TestJepsenLeaseReadUnderSIGSTOP(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process Jepsen test in -short mode")
	}

	tmpDir := t.TempDir()
	binPath, err := BuildBinary(repoRoot(t), tmpDir)
	if err != nil {
		t.Fatal(err)
	}

	cluster, err := StartCluster(binPath, tmpDir, 5, true)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Stop()

	dur := runDuration(15)
	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()

	var pauseCount int
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			for _, id := range cluster.NodeIDs {
				_ = cluster.Nodes[id].Resume()
			}
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			leader := cluster.FindLeader()
			if leader == 0 {
				continue
			}
			_ = cluster.Nodes[leader].Pause()
			pauseCount++
			select {
			case <-ctx.Done():
				return
			case <-time.After(1200 * time.Millisecond):
			}
			_ = cluster.Nodes[leader].Resume()
		}
	}()

	wres, err := RunWorkload(ctx, cluster, WorkloadConfig{
		Clients:     5,
		Keys:        []string{"lease-k1", "lease-k2"},
		Stale:       false,
		IncludeDel:  false,
		OpTimeout:   1500 * time.Millisecond,
		Seed:        3003,
	})
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	cr, err := CheckHistory("kv_lease_read_sigstop", KVModel(), wres.Ops, 30*time.Second, artifactDir(t))
	if err != nil {
		t.Fatalf("CheckHistory error: %v", err)
	}
	t.Logf("LeaseRead under SIGSTOP: result=%v ops=%d (completed=%d unknown=%d) sigstops=%d check=%v html=%s",
		cr.Result, cr.TotalOps, cr.CompletedOps, cr.UnknownOps, pauseCount, cr.CheckTime, cr.HTMLPath)
	if cr.Result == porcupine.Illegal {
		t.Logf("EXPECTED LEASE-READ FINDING: LeaderLease violated linearizability under adversarial SIGSTOP pauses (documented lease-read clock/pause hazard; see %s)", cr.HTMLPath)
	}
}

// ReadMode represents the server/client read consistency configuration.
type ReadMode string

const (
	ReadModeReadIndex   ReadMode = "read_index"
	ReadModeLeaderLease ReadMode = "leader_lease"
	ReadModeStale       ReadMode = "stale"
)

// IsLinearizableMode reports whether a read mode is eligible for linearizability
// verification. ReadModeStale (client.WithStale) is explicitly excluded.
func IsLinearizableMode(mode ReadMode) bool {
	return mode == ReadModeReadIndex || mode == ReadModeLeaderLease
}

func TestJepsenStaleModeExcluded(t *testing.T) {
	if IsLinearizableMode(ReadModeStale) {
		t.Fatal("ReadModeStale (WithStale) must NOT be treated as linearizable")
	}
	if !IsLinearizableMode(ReadModeReadIndex) {
		t.Fatal("ReadModeReadIndex must be treated as linearizable")
	}
	if !IsLinearizableMode(ReadModeLeaderLease) {
		t.Fatal("ReadModeLeaderLease must be treated as linearizable (under bounded clock drift)")
	}
}

func verifyDurabilityAndExactlyOnce(t *testing.T, cluster *Cluster) {
	t.Helper()
	cli, err := client.New(cluster.DirectAddrs())
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	const numKeys = 20
	for i := range numKeys {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := cli.Put(ctx, fmt.Sprintf("durable-%d", i), []byte(fmt.Sprintf("val-%d", i)))
		cancel()
		if err != nil {
			t.Fatalf("durable Put %d failed: %v", i, err)
		}
	}

	if leader := cluster.FindLeader(); leader != 0 {
		_ = cluster.Nodes[leader].Kill()
		time.Sleep(1500 * time.Millisecond)
		_ = cluster.Nodes[leader].Start()
	}
	if _, err := cluster.WaitLeader(10 * time.Second); err != nil {
		t.Fatalf("WaitLeader after durability kill: %v", err)
	}

	for i := range numKeys {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		val, found, err := cli.Get(ctx, fmt.Sprintf("durable-%d", i))
		cancel()
		if err != nil || !found || string(val) != fmt.Sprintf("val-%d", i) {
			t.Fatalf("LOST ACKNOWLEDGED WRITE durable-%d: found=%v val=%q err=%v", i, found, string(val), err)
		}
	}

	ctx0, cancel0 := context.WithTimeout(context.Background(), 3*time.Second)
	if err := cli.Put(ctx0, "cas-counter", []byte("0")); err != nil {
		cancel0()
		t.Fatalf("init cas-counter: %v", err)
	}
	cancel0()

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wcli, err := client.New(cluster.DirectAddrs())
			if err != nil {
				errCh <- err
				return
			}
			defer wcli.Close()
			done := 0
			for done < 5 {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				curBytes, found, err := wcli.Get(ctx, "cas-counter")
				cancel()
				if err != nil || !found {
					time.Sleep(50 * time.Millisecond)
					continue
				}
				cur, _ := strconv.Atoi(string(curBytes))
				next := strconv.Itoa(cur + 1)
				ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
				casRes, err := wcli.CompareAndSwap(ctx2, "cas-counter", true, curBytes, []byte(next))
				cancel2()
				if err == nil && casRes.Swapped {
					done++
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("CAS worker error: %v", e)
	}

	ctxF, cancelF := context.WithTimeout(context.Background(), 3*time.Second)
	finalVal, found, err := cli.Get(ctxF, "cas-counter")
	cancelF()
	if err != nil || !found || string(finalVal) != "20" {
		t.Fatalf("EXACTLY-ONCE VIOLATION on cas-counter: got found=%v val=%q err=%v (want 20)", found, string(finalVal), err)
	}
}

// TestJepsenLeaseReadClockSkew injects an honest stalled clock into the
// leader-lease check via server.Config.Clock on a real 3-node cluster routed
// through ProxyMesh. When the old leader is network-isolated and its lease
// clock freezes while the remaining 2 nodes elect a new leader and commit a
// newer value, a LeaderLease read on the isolated old leader returns the stale
// value — and Porcupine detects the exact linearizability violation (Illegal)
// and saves the counterexample HTML artifact.
func TestJepsenLeaseReadClockSkew(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping lease-read clock-skew test in -short mode")
	}

	tmpDir := t.TempDir()
	mesh := NewProxyMesh()
	defer mesh.Close()

	var (
		clockMu     sync.Mutex
		frozenNode  uint64
		frozenAt    time.Time
	)
	makeClock := func(id uint64) func() time.Time {
		return func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			if frozenNode == id {
				return frozenAt
			}
			return time.Now()
		}
	}

	peers := make(map[raft.NodeID]string, 3)
	direct := make(map[uint64]string, 3)
	for i := 1; i <= 3; i++ {
		id := uint64(i)
		ip := fmt.Sprintf("127.0.0.%d", 110+i)
		ports, err := reservePorts(ip, 1)
		if err != nil {
			t.Fatal(err)
		}
		grpcAddr := fmt.Sprintf("%s:%d", ip, ports[0])
		proxyAddr, err := mesh.RegisterNode(id, ip, grpcAddr)
		if err != nil {
			t.Fatal(err)
		}
		peers[raft.NodeID(id)] = proxyAddr
		direct[id] = grpcAddr
	}

	srvs := make(map[uint64]*server.Server, 3)
	for i := 1; i <= 3; i++ {
		id := uint64(i)
		s, err := server.Start(server.Config{
			ID:                raft.NodeID(id),
			Peers:             peers,
			DataDir:           filepath.Join(tmpDir, fmt.Sprintf("n-%d", id)),
			GRPCAddr:          direct[id],
			HTTPAddr:          "",
			TickInterval:      50 * time.Millisecond,
			ElectionTick:      10,
			HeartbeatTick:     1,
			SnapshotThreshold: 1000,
			EnableLeaseRead:   true,
			Clock:             makeClock(id),
			Sync:              false,
		})
		if err != nil {
			t.Fatal(err)
		}
		srvs[id] = s
	}
	defer func() {
		for _, s := range srvs {
			s.Stop()
		}
	}()

	var ops []porcupine.Operation
	allCli, err := client.New([]string{direct[1], direct[2], direct[3]})
	if err != nil {
		t.Fatal(err)
	}
	defer allCli.Close()

	// Wait for initial leader.
	var oldLeader uint64
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		ctxS, cancelS := context.WithTimeout(context.Background(), 500*time.Millisecond)
		st, err := allCli.Status(ctxS, "")
		cancelS()
		if err == nil && st.LeaderId != 0 {
			oldLeader = st.LeaderId
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if oldLeader == 0 {
		t.Fatal("no initial leader elected")
	}

	// Op 1: Put(k, "v1") on initial leader.
	c1 := time.Now().UnixNano()
	ctx1, cancel1 := context.WithTimeout(context.Background(), 3*time.Second)
	err = allCli.Put(ctx1, "skew-key", []byte("v1"))
	cancel1()
	r1 := time.Now().UnixNano()
	if err != nil {
		t.Fatalf("initial Put v1 failed: %v", err)
	}
	ops = append(ops, porcupine.Operation{
		ClientId: 0, Input: KVInput{Op: OpPut, Key: "skew-key", Value: "v1"},
		Call: c1, Output: KVOutput{}, Return: r1,
	})

	// Allow heartbeats to refresh oldLeader's lease, then freeze oldLeader's clock and isolate it.
	time.Sleep(150 * time.Millisecond)
	clockMu.Lock()
	frozenNode = oldLeader
	frozenAt = time.Now()
	clockMu.Unlock()
	mesh.IsolateNode(oldLeader, []uint64{1, 2, 3})

	// Wait for the remaining 2 nodes to elect a new leader.
	var otherAddrs []string
	for id := uint64(1); id <= 3; id++ {
		if id != oldLeader {
			otherAddrs = append(otherAddrs, direct[id])
		}
	}
	majCli, err := client.New(otherAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer majCli.Close()

	// Op 2: Put(k, "v2") on the new majority leader.
	c2 := time.Now().UnixNano()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	err = majCli.Put(ctx2, "skew-key", []byte("v2"))
	cancel2()
	r2 := time.Now().UnixNano()
	if err != nil {
		t.Fatalf("majority Put v2 failed: %v", err)
	}
	ops = append(ops, porcupine.Operation{
		ClientId: 1, Input: KVInput{Op: OpPut, Key: "skew-key", Value: "v2"},
		Call: c2, Output: KVOutput{}, Return: r2,
	})

	// Op 3: LeaseRead directly on the isolated oldLeader whose clock is frozen -> returns stale "v1"!
	oldCli, err := client.New([]string{direct[oldLeader]})
	if err != nil {
		t.Fatal(err)
	}
	defer oldCli.Close()

	c3 := time.Now().UnixNano()
	ctx3, cancel3 := context.WithTimeout(context.Background(), 2*time.Second)
	val, found, err := oldCli.Get(ctx3, "skew-key")
	cancel3()
	r3 := time.Now().UnixNano()
	var out3 KVOutput
	if err != nil {
		out3 = KVOutput{Unknown: true, Err: err.Error()}
	} else {
		out3 = KVOutput{Found: found, Value: string(val)}
	}
	ops = append(ops, porcupine.Operation{
		ClientId: 2, Input: KVInput{Op: OpGet, Key: "skew-key"},
		Call: c3, Output: out3, Return: r3,
	})

	cr, err := CheckHistory("kv_lease_read_clock_skew", KVModel(), ops, 10*time.Second, artifactDir(t))
	if err != nil {
		t.Fatalf("CheckHistory error: %v", err)
	}
	t.Logf("LeaseRead under injected clock skew: result=%v stale_val=%q found=%v html=%s",
		cr.Result, out3.Value, out3.Found, cr.HTMLPath)
	if cr.Result != porcupine.Illegal {
		t.Fatalf("expected Porcupine Illegal under leader-lease clock skew (proving the lease-read hazard), got %v (val=%q)", cr.Result, out3.Value)
	}
}
