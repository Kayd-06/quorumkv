package server_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	pb "github.com/Kayd-06/quorumkv/proto"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func startTightFlowControlCluster(t *testing.T, queueSize int, maxUncommitted uint64) (map[raft.NodeID]*server.Server, []string, []string) {
	t.Helper()
	tmp := t.TempDir()
	peers := make(map[raft.NodeID]string, 3)
	grpcAddrs := make([]string, 3)
	httpAddrs := make([]string, 3)
	for i := range 3 {
		grpcAddrs[i] = fmt.Sprintf("127.0.0.1:%d", freePort(t))
		httpAddrs[i] = fmt.Sprintf("127.0.0.1:%d", freePort(t))
		peers[raft.NodeID(i+1)] = grpcAddrs[i]
	}
	srvs := make(map[raft.NodeID]*server.Server, 3)
	for i := range 3 {
		id := raft.NodeID(i + 1)
		s, err := server.Start(server.Config{
			ID:                        id,
			Peers:                     peers,
			DataDir:                   filepath.Join(tmp, fmt.Sprintf("n%d", id)),
			GRPCAddr:                  grpcAddrs[i],
			HTTPAddr:                  httpAddrs[i],
			TickInterval:              30 * time.Millisecond,
			ElectionTick:              10,
			HeartbeatTick:             1,
			SnapshotThreshold:         100000,
			ProposalQueueSize:         queueSize,
			MaxUncommittedEntriesSize: maxUncommitted,
			Sync:                      true,
		})
		if err != nil {
			for _, st := range srvs {
				st.Stop()
			}
			t.Fatalf("start node %d: %v", id, err)
		}
		srvs[id] = s
	}
	t.Cleanup(func() {
		for _, s := range srvs {
			s.Stop()
		}
	})
	return srvs, grpcAddrs, httpAddrs
}

func readVmHWMKiB() uint64 {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, _ := strconv.ParseUint(fields[1], 10, 64)
				return v
			}
		}
	}
	return 0
}

func TestServerOverloadBackpressure(t *testing.T) {
	_, grpcAddrs, httpAddrs := startTightFlowControlCluster(t, 4, 4096)

	cl, err := client.New(grpcAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()
	leaderID, leaderAddr := waitForLeader(t, cl, grpcAddrs, 10*time.Second)
	leaderHTTP := "http://" + httpAddrs[leaderID-1]

	// Seed one write so the leader has committed in its term and followers are in Replicate.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := cl.Put(ctx, "seed", []byte("ok")); err != nil {
		cancel()
		t.Fatalf("seed put: %v", err)
	}
	cancel()

	conn, err := grpc.NewClient(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	rawKV := pb.NewKVClient(conn)

	var (
		grpcOK        atomic.Int64
		grpcExhausted atomic.Int64
		httpOK        atomic.Int64
		http429       atomic.Int64
		retryAfterOK  atomic.Int64
		peakHeap      atomic.Uint64
	)
	payload := bytes.Repeat([]byte("x"), 2048)
	httpBody := []byte(fmt.Sprintf(`{"value":"%s"}`, string(payload)))

	stopMem := make(chan struct{})
	var memWG sync.WaitGroup
	memWG.Add(1)
	go func() {
		defer memWG.Done()
		var ms runtime.MemStats
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stopMem:
				return
			case <-tick.C:
				runtime.ReadMemStats(&ms)
				for {
					cur := peakHeap.Load()
					if ms.HeapAlloc <= cur || peakHeap.CompareAndSwap(cur, ms.HeapAlloc) {
						break
					}
				}
			}
		}
	}()

	const grpcWorkers = 48
	const httpWorkers = 24
	const opsPerWorker = 25

	var wg sync.WaitGroup
	for w := range grpcWorkers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				opCtx, opCancel := context.WithTimeout(context.Background(), 3*time.Second)
				_, err := rawKV.Put(opCtx, &pb.PutRequest{
					Key:   fmt.Sprintf("ov-g-%d-%d", id, i),
					Value: payload,
				})
				opCancel()
				if err == nil {
					grpcOK.Add(1)
				} else if st, ok := status.FromError(err); ok && st.Code() == codes.ResourceExhausted {
					grpcExhausted.Add(1)
				}
			}
		}(w)
	}

	httpClient := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			MaxIdleConnsPerHost: httpWorkers,
			DialContext:         (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		},
	}
	for w := range httpWorkers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("%s/v1/kv/ov-h-%d-%d", leaderHTTP, id, i), bytes.NewReader(httpBody))
				resp, err := httpClient.Do(req)
				if err != nil {
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				switch resp.StatusCode {
				case http.StatusOK:
					httpOK.Add(1)
				case http.StatusTooManyRequests:
					http429.Add(1)
					if resp.Header.Get("Retry-After") != "" {
						retryAfterOK.Add(1)
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(stopMem)
	memWG.Wait()

	// Verify server stays up and serves normal writes cleanly after overload.
	postCtx, postCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer postCancel()
	if err := cl.Put(postCtx, "after-overload", []byte("healthy")); err != nil {
		t.Fatalf("post-overload put failed: %v", err)
	}
	val, found, err := cl.Get(postCtx, "after-overload")
	if err != nil || !found || string(val) != "healthy" {
		t.Fatalf("post-overload get = (%q, %v, %v), want healthy", val, found, err)
	}

	// Verify /metrics exposes dropped proposals, uncommitted bytes, and follower progress states.
	mResp, err := http.Get(leaderHTTP + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	metricsBytes, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	metrics := string(metricsBytes)
	for _, want := range []string{
		"quorumkv_raft_proposals_dropped_total",
		"quorumkv_raft_uncommitted_bytes",
		"quorumkv_raft_follower_progress_state{peer=",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("/metrics missing %q", want)
		}
	}

	vmHWMKiB := readVmHWMKiB()
	t.Logf("overload test: grpc_ok=%d grpc_resource_exhausted=%d http_ok=%d http_429=%d retry_after=%d peak_heap_mib=%.2f peak_rss_mib=%.2f",
		grpcOK.Load(), grpcExhausted.Load(), httpOK.Load(), http429.Load(), retryAfterOK.Load(),
		float64(peakHeap.Load())/(1024*1024), float64(vmHWMKiB)/1024.0)

	if grpcExhausted.Load() == 0 {
		t.Fatal("expected gRPC ResourceExhausted responses under overload")
	}
	if http429.Load() == 0 {
		t.Fatal("expected HTTP 429 responses under overload")
	}
	if retryAfterOK.Load() != http429.Load() {
		t.Fatalf("expected Retry-After header on every 429: got %d/%d", retryAfterOK.Load(), http429.Load())
	}
	if grpcOK.Load()+httpOK.Load() == 0 {
		t.Fatal("expected some writes to succeed during overload")
	}
}

func TestClientRetryOnOverloadExactlyOnce(t *testing.T) {
	_, grpcAddrs, _ := startTightFlowControlCluster(t, 4, 4096)

	cl, err := client.New(grpcAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()
	waitForLeader(t, cl, grpcAddrs, 10*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Run 16 concurrent clients submitting 10 writes each with 2 KiB payloads
	// against the tight 4 KiB uncommitted cap; Go client retries ResourceExhausted
	// with jittered backoff while preserving (ClientID, SeqNum).
	const workers = 16
	const perWorker = 10
	payload := bytes.Repeat([]byte("z"), 2048)

	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			wcl, err := client.New(grpcAddrs)
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = wcl.Close() }()
			for i := range perWorker {
				key := fmt.Sprintf("retry-%d-%d", id, i)
				if err := wcl.Put(ctx, key, payload); err != nil {
					errCh <- fmt.Errorf("put %s: %w", key, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	items, err := cl.Scan(ctx, "retry-", "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != workers*perWorker {
		t.Fatalf("got %d keys, want %d", len(items), workers*perWorker)
	}
}
