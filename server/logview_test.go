package server_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
)

func TestNodeStateLogSummariesForTxnAndCompact(t *testing.T) {
	gAddr := reservePort(t)
	hAddr := reservePort(t)
	srv, err := server.Start(server.Config{
		ID:            1,
		Peers:         map[raft.NodeID]string{1: gAddr},
		DataDir:       filepath.Join(t.TempDir(), "n1"),
		GRPCAddr:      gAddr,
		HTTPAddr:      hAddr,
		TickInterval:  20 * time.Millisecond,
		ElectionTick:  5,
		HeartbeatTick: 1,
		Sync:          false,
	})
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	defer srv.Stop()

	cli, err := client.New([]string{gAddr})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cli.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := cli.Put(ctx, "acct:a", []byte("100"))
		cancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := cli.Txn(ctx).
		If(client.Value("acct:a", "=", "100")).
		Then(client.OpPut("acct:a", "70"), client.OpPut("acct:b", "30")).
		Commit()
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if _, err := cli.Compact(ctx, res.Revision); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	st := srv.NodeState()
	if st.AppliedIndex == 0 || st.AppliedIndex > st.CommitIndex {
		t.Fatalf("unexpected AppliedIndex=%d CommitIndex=%d", st.AppliedIndex, st.CommitIndex)
	}
	var sawTxn, sawCompact bool
	for _, e := range st.LogEntries {
		if strings.HasPrefix(e.Summary, "TXN if=1 then=2 else=0") {
			sawTxn = true
		}
		if strings.HasPrefix(e.Summary, "COMPACT rev=") {
			sawCompact = true
		}
	}
	if !sawTxn {
		t.Fatalf("expected TXN summary in LogEntries, got %+v", st.LogEntries)
	}
	if !sawCompact {
		t.Fatalf("expected COMPACT summary in LogEntries, got %+v", st.LogEntries)
	}
}
