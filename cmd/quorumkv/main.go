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

	"net/http"

	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
	"github.com/Kayd-06/quorumkv/ui"
	"github.com/Kayd-06/quorumkv/version"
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
	return peers, nil
}

func parseAddrs(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func main() {
	id := flag.Uint64("id", 1, "unique non-zero Raft node ID")
	peersRaw := flag.String("peers", "", "comma-separated id=grpc_addr list for initial cluster bootstrap")
	joinRaw := flag.String("join", "", "comma-separated gRPC addresses of an existing cluster to join")
	dataDir := flag.String("data-dir", "./data", "directory for WAL segments and snapshots")
	grpcAddr := flag.String("grpc-addr", ":7001", "gRPC listen address")
	httpAddr := flag.String("http-addr", ":8001", "HTTP/JSON + /metrics listen address (empty disables)")
	tickMs := flag.Int("tick-ms", 50, "Raft logical tick interval in milliseconds")
	electionTicks := flag.Int("election-ticks", 10, "base election timeout in ticks")
	heartbeatTicks := flag.Int("heartbeat-ticks", 1, "leader heartbeat interval in ticks")
	snapshotThreshold := flag.Uint64("snapshot-threshold", 1000, "auto-snapshot every N applied entries (0 disables)")
	catchUpThreshold := flag.Uint64("catchup-threshold", 10, "max log lag before auto-promoting a learner")
	proposalQueueSize := flag.Int("proposal-queue-size", 256, "max buffered proposals before rejecting with ResourceExhausted/429")
	maxUncommittedBytes := flag.Uint64("max-uncommitted-bytes", 16*1024*1024, "max uncommitted proposal payload bytes on leader")
	maxInflightMsgs := flag.Int("max-inflight-msgs", 0, "max in-flight pipelined AppendEntries per follower (0 = Raft default 256; 1 disables pipelining)")
	maxInflightBytes := flag.Uint64("max-inflight-bytes", 0, "max in-flight pipelined AppendEntries bytes per follower (0 = Raft default 8 MiB)")
	leaseRead := flag.Bool("lease-read", false, "enable leader-lease linearizable reads (assumes bounded clock drift < election_timeout/2)")
	syncWAL := flag.Bool("sync", true, "fsync WAL writes to disk")
	uiAddr := flag.String("ui-addr", "", "optional embedded 3D cluster visualizer address (e.g. 127.0.0.1:8090)")
	demoFaults := flag.Bool("demo-faults", false, "enable interactive fault-injection API in the embedded UI (unsafe for production)")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(version.Version)
		return
	}

	if err := validateFlags(*id, *tickMs, *electionTicks, *heartbeatTicks, *proposalQueueSize, *maxInflightMsgs); err != nil {
		log.Fatalf("quorumkv: invalid flag: %v", err)
	}

	joinAddrs := parseAddrs(*joinRaw)
	var peers map[raft.NodeID]string
	var err error
	if *peersRaw != "" {
		peers, err = parsePeers(*peersRaw)
		if err != nil {
			log.Fatalf("quorumkv: %v", err)
		}
	} else if len(joinAddrs) == 0 {
		peers = map[raft.NodeID]string{raft.NodeID(*id): *grpcAddr}
	}

	srv, err := server.Start(server.Config{
		ID:                        raft.NodeID(*id),
		Peers:                     peers,
		JoinAddrs:                 joinAddrs,
		DataDir:                   *dataDir,
		GRPCAddr:                  *grpcAddr,
		HTTPAddr:                  *httpAddr,
		TickInterval:              time.Duration(*tickMs) * time.Millisecond,
		ElectionTick:              *electionTicks,
		HeartbeatTick:             *heartbeatTicks,
		SnapshotThreshold:         *snapshotThreshold,
		CatchUpThreshold:          *catchUpThreshold,
		ProposalQueueSize:         *proposalQueueSize,
		MaxUncommittedEntriesSize: *maxUncommittedBytes,
		MaxInflightMsgs:           *maxInflightMsgs,
		MaxInflightBytes:          *maxInflightBytes,
		EnableLeaseRead:           *leaseRead,
		Sync:                      *syncWAL,
	})
	if err != nil {
		log.Fatalf("quorumkv: start failed: %v", err)
	}

	var uiSrv *http.Server
	if *uiAddr != "" {
		backend := ui.NewSingleNodeBackend(srv, *demoFaults)
		uiSrv = &http.Server{Addr: *uiAddr, Handler: ui.NewHandler(backend)}
		go func() {
			log.Printf("quorumkv embedded UI listening on http://%s (demo_faults=%v)", *uiAddr, *demoFaults)
			if err := uiSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("quorumkv UI server error: %v", err)
			}
		}()
	}

	log.Printf("quorumkv node %d listening (grpc=%s http=%s data=%s join=%v lease_read=%v sync=%v)",
		*id, srv.GRPCAddr(), srv.HTTPAddr(), *dataDir, len(joinAddrs) > 0, *leaseRead, *syncWAL)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-sigCh:
		log.Printf("quorumkv node %d shutting down on signal %v", *id, sig)
		if uiSrv != nil {
			_ = uiSrv.Close()
		}
		srv.Stop()
	case <-srv.Done():
		log.Printf("quorumkv node %d exited cleanly (removed from cluster)", *id)
	}
}

func validateFlags(id uint64, tickMs, electionTicks, heartbeatTicks, proposalQueueSize, maxInflightMsgs int) error {
	if id == 0 {
		return fmt.Errorf("--id must be > 0")
	}
	if tickMs <= 0 {
		return fmt.Errorf("--tick-ms must be > 0 (got %d)", tickMs)
	}
	if electionTicks <= 0 {
		return fmt.Errorf("--election-ticks must be > 0 (got %d)", electionTicks)
	}
	if heartbeatTicks <= 0 {
		return fmt.Errorf("--heartbeat-ticks must be > 0 (got %d)", heartbeatTicks)
	}
	if heartbeatTicks >= electionTicks {
		return fmt.Errorf("--heartbeat-ticks (%d) must be < --election-ticks (%d)", heartbeatTicks, electionTicks)
	}
	if proposalQueueSize < 0 {
		return fmt.Errorf("--proposal-queue-size must be >= 0 (got %d)", proposalQueueSize)
	}
	if maxInflightMsgs < 0 {
		return fmt.Errorf("--max-inflight-msgs must be >= 0 (got %d)", maxInflightMsgs)
	}
	return nil
}
