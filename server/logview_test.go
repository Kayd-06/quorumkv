package server_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
)

// TestNodeStateLogEntriesSurviveRestart guards the visualizer log view: the
// /debug/raft-state log entries used to come from an in-memory cache that only
// recorded entries appended since process start, so a restarted node reported
// "no entries" while its commit index was > 0.
func TestNodeStateLogEntriesSurviveRestart(t *testing.T) {
	srvs, addrs, tmp, cleanup := startLogViewCluster(t)
	defer cleanup()

	cl, err := client.New(addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := cl.Put(ctx, fmt.Sprintf("restart-key-%d", i), []byte("value")); err != nil {
			cancel()
			t.Fatalf("put %d: %v", i, err)
		}
		cancel()
	}

	// Pick a follower and restart it on the same data dir and ports.
	var victim raft.NodeID
	for id, s := range srvs {
		if s.NodeState().Role != "Leader" {
			victim = id
			break
		}
	}
	if victim == 0 {
		t.Fatal("no follower found")
	}
	before := srvs[victim].NodeState()
	if len(before.LogEntries) == 0 {
		t.Fatalf("node %d has no log entries before restart", victim)
	}
	srvs[victim].Stop()

	var restarted *server.Server
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		restarted, err = server.Start(server.Config{
			ID:            victim,
			Peers:         peerMap(addrs),
			DataDir:       filepath.Join(tmp, fmt.Sprintf("n%d", victim)),
			GRPCAddr:      addrs[int(victim)-1],
			TickInterval:  30 * time.Millisecond,
			ElectionTick:  10,
			HeartbeatTick: 1,
		})
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("restart node %d: %v", victim, err)
	}
	srvs[victim] = restarted

	deadline = time.Now().Add(10 * time.Second)
	var after server.NodeStateView
	for time.Now().Before(deadline) {
		after = restarted.NodeState()
		if after.CommitIndex >= before.CommitIndex && after.CommitIndex > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if after.CommitIndex == 0 {
		t.Fatalf("restarted node %d never recovered commit index", victim)
	}
	if len(after.LogEntries) == 0 {
		t.Fatalf("restarted node %d reports commit index %d but zero log entries", victim, after.CommitIndex)
	}
	last := after.LogEntries[len(after.LogEntries)-1]
	if last.Index != after.LastIndex {
		t.Fatalf("restarted node %d: last log view index %d != last index %d", victim, last.Index, after.LastIndex)
	}
	if after.FirstIndex != after.SnapshotIndex+1 {
		t.Fatalf("first index %d != snapshot index %d + 1", after.FirstIndex, after.SnapshotIndex)
	}
}

func peerMap(addrs []string) map[raft.NodeID]string {
	m := make(map[raft.NodeID]string, len(addrs))
	for i, a := range addrs {
		m[raft.NodeID(i+1)] = a
	}
	return m
}

func startLogViewCluster(t *testing.T) (map[raft.NodeID]*server.Server, []string, string, func()) {
	t.Helper()
	tmp := t.TempDir()
	addrs := []string{reservePort(t), reservePort(t), reservePort(t)}
	peers := peerMap(addrs)
	srvs := make(map[raft.NodeID]*server.Server, 3)
	for id, addr := range peers {
		s, err := server.Start(server.Config{
			ID:            id,
			Peers:         peers,
			DataDir:       filepath.Join(tmp, fmt.Sprintf("n%d", id)),
			GRPCAddr:      addr,
			TickInterval:  30 * time.Millisecond,
			ElectionTick:  10,
			HeartbeatTick: 1,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("start node %d: %v", id, err)
		}
		srvs[id] = s
	}
	return srvs, addrs, tmp, func() {
		for _, s := range srvs {
			if s != nil {
				s.Stop()
			}
		}
	}
}
