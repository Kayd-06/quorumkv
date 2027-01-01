package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
)

func parsePeers(raw string) (map[raft.NodeID]string, error) {
	peers := make(map[raft.NodeID]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid peer entry %q (expected id=host:port)", part)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(kv[0]), 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("invalid peer id in %q", part)
		}
		peers[raft.NodeID(id)] = strings.TrimSpace(kv[1])
	}
	if len(peers) == 0 {
		return nil, fmt.Errorf("at least one peer is required")
	}
	return peers, nil
}

func main() {
	id := flag.Uint64("id", 1, "unique non-zero Raft node ID")
	peersRaw := flag.String("peers", "1=127.0.0.1:7001", "comma-separated id=grpc_addr list")
	dataDir := flag.String("data-dir", "./data", "directory for WAL segments and snapshots")
	grpcAddr := flag.String("grpc-addr", ":7001", "gRPC listen address")
	httpAddr := flag.String("http-addr", ":8001", "HTTP/JSON + /metrics listen address (empty disables)")
	tickMs := flag.Int("tick-ms", 50, "Raft logical tick interval in milliseconds")
	electionTicks := flag.Int("election-ticks", 10, "base election timeout in ticks")
	heartbeatTicks := flag.Int("heartbeat-ticks", 1, "leader heartbeat interval in ticks")
	snapshotThreshold := flag.Uint64("snapshot-threshold", 1000, "auto-snapshot every N applied entries (0 disables)")
	leaseRead := flag.Bool("lease-read", false, "enable leader-lease linearizable reads (assumes bounded clock drift < election_timeout/2)")
	syncWAL := flag.Bool("sync", true, "fsync WAL writes to disk")
	flag.Parse()

	peers, err := parsePeers(*peersRaw)
	if err != nil {
		log.Fatalf("quorumkv: %v", err)
	}

	srv, err := server.Start(server.Config{
		ID:                raft.NodeID(*id),
		Peers:             peers,
		DataDir:           *dataDir,
		GRPCAddr:          *grpcAddr,
		HTTPAddr:          *httpAddr,
		TickInterval:      time.Duration(*tickMs) * time.Millisecond,
		ElectionTick:      *electionTicks,
		HeartbeatTick:     *heartbeatTicks,
		SnapshotThreshold: *snapshotThreshold,
		EnableLeaseRead:   *leaseRead,
		Sync:              *syncWAL,
	})
	if err != nil {
		log.Fatalf("quorumkv: start failed: %v", err)
	}

	log.Printf("quorumkv node %d listening (grpc=%s http=%s data=%s lease_read=%v sync=%v)",
		*id, srv.GRPCAddr(), srv.HTTPAddr(), *dataDir, *leaseRead, *syncWAL)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	log.Printf("quorumkv node %d shutting down on signal %v", *id, sig)
	srv.Stop()
}
