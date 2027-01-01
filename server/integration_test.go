package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
)

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return port
}

func waitForLeader(t *testing.T, cl *client.Client, addrs []string, timeout time.Duration) (uint64, string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		for _, addr := range addrs {
			st, err := cl.Status(ctx, addr)
			if err == nil && st.Role == "Leader" && st.LeaderId != 0 {
				cancel()
				return st.LeaderId, addr
			}
		}
		cancel()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for leader among %v", addrs)
	return 0, ""
}

func TestMultiProcessLeaderKillAndSnapshotCatchUp(t *testing.T) {
	tmpDir := t.TempDir()
	binPath := filepath.Join(tmpDir, "quorumkv")

	buildCmd := exec.Command("go", "build", "-o", binPath, "../cmd/quorumkv")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build quorumkv binary: %v: %s", err, out)
	}

	grpcPorts := []int{freePort(t), freePort(t), freePort(t)}
	httpPorts := []int{freePort(t), freePort(t), freePort(t)}
	grpcAddrs := []string{
		fmt.Sprintf("127.0.0.1:%d", grpcPorts[0]),
		fmt.Sprintf("127.0.0.1:%d", grpcPorts[1]),
		fmt.Sprintf("127.0.0.1:%d", grpcPorts[2]),
	}
	httpAddrs := []string{
		fmt.Sprintf("127.0.0.1:%d", httpPorts[0]),
		fmt.Sprintf("127.0.0.1:%d", httpPorts[1]),
		fmt.Sprintf("127.0.0.1:%d", httpPorts[2]),
	}
	peersArg := fmt.Sprintf("1=%s,2=%s,3=%s", grpcAddrs[0], grpcAddrs[1], grpcAddrs[2])
	dataDirs := []string{
		filepath.Join(tmpDir, "node1"),
		filepath.Join(tmpDir, "node2"),
		filepath.Join(tmpDir, "node3"),
	}

	procs := make([]*exec.Cmd, 3)
	startNode := func(idx int) {
		cmd := exec.Command(binPath,
			fmt.Sprintf("--id=%d", idx+1),
			"--peers="+peersArg,
			"--data-dir="+dataDirs[idx],
			"--grpc-addr="+grpcAddrs[idx],
			"--http-addr="+httpAddrs[idx],
			"--tick-ms=30",
			"--election-ticks=10",
			"--heartbeat-ticks=1",
			"--snapshot-threshold=15",
			"--sync=true",
		)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("start node %d: %v", idx+1, err)
		}
		procs[idx] = cmd
	}
	defer func() {
		for _, p := range procs {
			if p != nil && p.Process != nil {
				_ = p.Process.Kill()
				_, _ = p.Process.Wait()
			}
		}
	}()

	for i := range 3 {
		startNode(i)
	}

	cl, err := client.New(grpcAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()

	leaderID, _ := waitForLeader(t, cl, grpcAddrs, 10*time.Second)
	t.Logf("initial 3-process leader elected: node %d", leaderID)

	// Verify HTTP/JSON gateway, /healthz, /readyz, /metrics against a follower.
	followerIdx := int(leaderID % 3) // 0..2 != leaderID-1
	followerHTTP := "http://" + httpAddrs[followerIdx]
	resp, err := http.Get(followerHTTP + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	resp, err = http.Get(followerHTTP + "/readyz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /readyz failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	// HTTP PUT forwarded from follower to leader.
	putReq, _ := http.NewRequest(http.MethodPut, followerHTTP+"/v1/kv/http-key", bytes.NewBufferString(`{"value":"http-val"}`))
	resp, err = http.DefaultClient.Do(putReq)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP PUT via follower failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	resp, err = http.Get(followerHTTP + "/v1/kv/http-key")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP GET via follower failed: err=%v resp=%v", err, resp)
	}
	var getBody map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&getBody)
	_ = resp.Body.Close()
	if getBody["value"] != "http-val" {
		t.Fatalf("HTTP GET value = %v, want http-val", getBody["value"])
	}

	// Verify /metrics contains Prometheus gauges/counters.
	resp, err = http.Get(followerHTTP + "/metrics")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics failed: err=%v", err)
	}
	metricsBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(metricsBytes), "quorumkv_raft_term") || !strings.Contains(string(metricsBytes), "quorumkv_wal_fsyncs_total") {
		t.Fatalf("missing expected metrics in /metrics output")
	}

	// Start concurrent writes + sequential CAS counter, then SIGKILL leader mid-write!
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := cl.Put(ctx, "counter", []byte("0")); err != nil {
		t.Fatalf("init counter: %v", err)
	}

	var (
		ackedMu sync.Mutex
		acked   = make(map[string]string)
		wg      sync.WaitGroup
		errCh   = make(chan error, 8)
	)

	// Worker 1: sequential CAS increments 0 -> 20 (proves no duplicates & no lost acked writes).
	wg.Add(1)
	go func() {
		defer wg.Done()
		c1, err := client.New(grpcAddrs)
		if err != nil {
			errCh <- err
			return
		}
		defer func() { _ = c1.Close() }()
		for i := range 20 {
			res, err := c1.CompareAndSwap(ctx, "counter", true, []byte(strconv.Itoa(i)), []byte(strconv.Itoa(i+1)))
			if err != nil {
				errCh <- fmt.Errorf("CAS %d->%d failed: %w", i, i+1, err)
				return
			}
			if !res.Swapped {
				errCh <- fmt.Errorf("CAS %d->%d did not swap (current=%q)", i, i+1, string(res.CurrentValue))
				return
			}
		}
	}()

	// Worker 2: Put keys k-00 .. k-29.
	wg.Add(1)
	go func() {
		defer wg.Done()
		c2, err := client.New(grpcAddrs)
		if err != nil {
			errCh <- err
			return
		}
		defer func() { _ = c2.Close() }()
		for i := range 30 {
			k := fmt.Sprintf("k-%02d", i)
			v := fmt.Sprintf("val-%02d", i)
			if err := c2.Put(ctx, k, []byte(v)); err != nil {
				errCh <- fmt.Errorf("Put %s failed: %w", k, err)
				return
			}
			ackedMu.Lock()
			acked[k] = v
			ackedMu.Unlock()
		}
	}()

	// Give workers a brief moment to be mid-flight, then SIGKILL the leader!
	time.Sleep(150 * time.Millisecond)
	killedIdx := int(leaderID - 1)
	t.Logf("SIGKILLing leader node %d mid-write", leaderID)
	if err := procs[killedIdx].Process.Kill(); err != nil {
		t.Fatalf("kill leader: %v", err)
	}
	_, _ = procs[killedIdx].Process.Wait()
	procs[killedIdx] = nil

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("write worker error across leader kill: %v", err)
	}

	// Verify final counter == 20 and every acknowledged key is present with exact value.
	val, found, err := cl.Get(ctx, "counter")
	if err != nil || !found || string(val) != "20" {
		t.Fatalf("counter after failover = (%q, %v, %v), want (20, true, nil)", string(val), found, err)
	}
	for k, want := range acked {
		got, ok, err := cl.Get(ctx, k)
		if err != nil || !ok || string(got) != want {
			t.Fatalf("key %s = (%q, %v, %v), want (%q, true, nil)", k, string(got), ok, err, want)
		}
	}

	// Confirm the surviving leader compacted past SnapshotThreshold (>= 15).
	survivingAddrs := make([]string, 0, 2)
	for i, a := range grpcAddrs {
		if i != killedIdx {
			survivingAddrs = append(survivingAddrs, a)
		}
	}
	newLeaderID, newLeaderAddr := waitForLeader(t, cl, survivingAddrs, 5*time.Second)
	stLead, err := cl.Status(ctx, newLeaderAddr)
	if err != nil {
		t.Fatalf("Status surviving leader: %v", err)
	}
	if stLead.SnapshotIndex == 0 {
		t.Fatalf("expected surviving leader (node %d) to have compacted a snapshot, got SnapshotIndex=0 (applied=%d)",
			newLeaderID, stLead.LastApplied)
	}
	t.Logf("surviving leader node %d compacted at SnapshotIndex=%d, LastApplied=%d",
		newLeaderID, stLead.SnapshotIndex, stLead.LastApplied)

	// Restart the killed node and verify it catches up via snapshot + tail entries.
	startNode(killedIdx)
	deadline := time.Now().Add(10 * time.Second)
	caughtUp := false
	for time.Now().Before(deadline) {
		st, err := cl.Status(ctx, grpcAddrs[killedIdx])
		if err == nil && st.LastApplied >= stLead.CommitIndex {
			caughtUp = true
			t.Logf("restarted node %d caught up: LastApplied=%d SnapshotIndex=%d",
				killedIdx+1, st.LastApplied, st.SnapshotIndex)
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !caughtUp {
		t.Fatalf("restarted node %d did not catch up to commitIndex %d", killedIdx+1, stLead.CommitIndex)
	}

	// Verify a direct stale local read on the restarted node returns counter=="20".
	directCl, err := client.New([]string{grpcAddrs[killedIdx]})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = directCl.Close() }()
	staleVal, ok, err := directCl.Get(ctx, "counter", client.WithStale())
	if err != nil || !ok || string(staleVal) != "20" {
		t.Fatalf("restarted node stale read counter = (%q, %v, %v), want (20, true, nil)", string(staleVal), ok, err)
	}
}

func TestInProcessLeaseReadsAndScan(t *testing.T) {
	ports := []int{freePort(t), freePort(t), freePort(t)}
	addrs := []string{
		fmt.Sprintf("127.0.0.1:%d", ports[0]),
		fmt.Sprintf("127.0.0.1:%d", ports[1]),
		fmt.Sprintf("127.0.0.1:%d", ports[2]),
	}
	peers := map[raft.NodeID]string{1: addrs[0], 2: addrs[1], 3: addrs[2]}

	srvs := make([]*server.Server, 3)
	for i := range 3 {
		srv, err := server.Start(server.Config{
			ID:              raft.NodeID(i + 1),
			Peers:           peers,
			DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", i+1)),
			GRPCAddr:        addrs[i],
			TickInterval:    25 * time.Millisecond,
			ElectionTick:    10,
			HeartbeatTick:   1,
			EnableLeaseRead: true,
			Sync:            false,
		})
		if err != nil {
			t.Fatalf("start node %d: %v", i+1, err)
		}
		srvs[i] = srv
	}
	defer func() {
		for _, s := range srvs {
			s.Stop()
		}
	}()

	cl, err := client.New(addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()

	waitForLeader(t, cl, addrs, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, k := range []string{"a:1", "a:2", "a:3", "b:1"} {
		if err := cl.Put(ctx, k, []byte("v-"+k)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	// Lease-backed linearizable Get and Scan.
	if v, ok, err := cl.Get(ctx, "a:2"); err != nil || !ok || string(v) != "v-a:2" {
		t.Fatalf("Get(a:2) = (%q, %v, %v)", string(v), ok, err)
	}
	items, err := cl.Scan(ctx, "a:", "", "", 2)
	if err != nil || len(items) != 2 || items[0].Key != "a:1" || items[1].Key != "a:2" {
		t.Fatalf("Scan(a:, limit=2) = (%+v, %v)", items, err)
	}
	deleted, err := cl.Delete(ctx, "b:1")
	if err != nil || !deleted {
		t.Fatalf("Delete(b:1) = (%v, %v), want (true, nil)", deleted, err)
	}
}
