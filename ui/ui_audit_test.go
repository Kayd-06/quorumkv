package ui_test

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
	"github.com/Kayd-06/quorumkv/ui"
)

type quietBackend struct{}

func (quietBackend) Snapshot() ui.ClusterSnapshot { return ui.ClusterSnapshot{} }
func (quietBackend) Subscribe() (<-chan server.RaftEvent, func()) {
	return make(chan server.RaftEvent), func() {}
}
func (quietBackend) DemoFaultsEnabled() bool               { return false }
func (quietBackend) KillNode(uint64) error                 { return nil }
func (quietBackend) RestartNode(uint64) error              { return nil }
func (quietBackend) SetLinkCut(uint64, uint64, bool) error { return nil }
func (quietBackend) HealAll() error                        { return nil }
func (quietBackend) PartitionMajority() error              { return nil }
func (quietBackend) IsolateLeader() error                  { return nil }
func (quietBackend) PutKey(string, string) error           { return nil }
func (quietBackend) DeleteKey(string) error                { return nil }
func (quietBackend) TransferLeader(uint64) error           { return nil }
func (quietBackend) AddMember(uint64) error                { return nil }
func (quietBackend) RemoveMember(uint64) error             { return nil }

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestSSEFlushesImmediatelyOnQuietNode(t *testing.T) {
	ts := httptest.NewServer(ui.NewHandler(quietBackend{}))
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/events did not flush headers immediately: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil {
		t.Fatalf("reading initial SSE line: %v", err)
	}
	if !strings.HasPrefix(line, ": connected") {
		t.Fatalf("expected ': connected' prelude, got %q", line)
	}
}

func TestSingleNodeBackendSnapshotRaceAndKeys(t *testing.T) {
	gAddr := freeAddr(t)
	hAddr := freeAddr(t)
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
		err := cli.Put(ctx, "hello", []byte("world"))
		cancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	b := ui.NewSingleNodeBackend(srv, false)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				snap := b.Snapshot()
				if len(snap.Nodes) != 1 {
					t.Errorf("expected 1 node, got %d", len(snap.Nodes))
				}
			}
		}()
	}
	wg.Wait()

	snap := b.Snapshot()
	found := false
	for _, kv := range snap.Keys {
		if kv.Key == "hello" && kv.Value == "world" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected SingleNodeBackend.Snapshot().Keys to contain hello=world, got %+v", snap.Keys)
	}
}
