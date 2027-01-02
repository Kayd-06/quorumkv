package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
)

type Result struct {
	ClusterSize int
	Workload    string
	Concurrency int
	Ops         int
	Elapsed     time.Duration
	Throughput  float64
	P50         time.Duration
	P99         time.Duration
}

func reservePort() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr, nil
}

func startCluster(n int, leaseRead bool, syncWAL bool) (map[raft.NodeID]*server.Server, *client.Client, string, error) {
	tmp, err := os.MkdirTemp("", "quorumkv-bench-*")
	if err != nil {
		return nil, nil, "", err
	}
	peers := make(map[raft.NodeID]string, n)
	addrs := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		addr, err := reservePort()
		if err != nil {
			_ = os.RemoveAll(tmp)
			return nil, nil, "", err
		}
		peers[raft.NodeID(i)] = addr
		addrs = append(addrs, addr)
	}
	srvs := make(map[raft.NodeID]*server.Server, n)
	for id, addr := range peers {
		s, err := server.Start(server.Config{
			ID:                id,
			Peers:             peers,
			DataDir:           filepath.Join(tmp, fmt.Sprintf("n%d", id)),
			GRPCAddr:          addr,
			TickInterval:      30 * time.Millisecond,
			ElectionTick:      10,
			HeartbeatTick:     1,
			SnapshotThreshold: 100000,
			EnableLeaseRead:   leaseRead,
			Sync:              syncWAL,
		})
		if err != nil {
			for _, st := range srvs {
				st.Stop()
			}
			_ = os.RemoveAll(tmp)
			return nil, nil, "", err
		}
		srvs[id] = s
	}
	cl, err := client.New(addrs)
	if err != nil {
		for _, st := range srvs {
			st.Stop()
		}
		_ = os.RemoveAll(tmp)
		return nil, nil, "", err
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := cl.Put(ctx, "warmup", []byte("ok"))
		cancel()
		if err == nil {
			return srvs, cl, tmp, nil
		}
		time.Sleep(30 * time.Millisecond)
	}
	_ = cl.Close()
	for _, st := range srvs {
		st.Stop()
	}
	_ = os.RemoveAll(tmp)
	return nil, nil, "", fmt.Errorf("timed out waiting for %d-node leader", n)
}

func stopCluster(srvs map[raft.NodeID]*server.Server, cl *client.Client, tmp string) {
	_ = cl.Close()
	for _, s := range srvs {
		s.Stop()
	}
	_ = os.RemoveAll(tmp)
}

func runWorkload(clusterSize int, workload string, conc, opsPerWorker int, leaseRead, syncWAL bool) (Result, error) {
	srvs, cl, tmp, err := startCluster(clusterSize, leaseRead, syncWAL)
	if err != nil {
		return Result{}, err
	}
	defer stopCluster(srvs, cl, tmp)

	// Seed a key for read workloads and warm up lease acks.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := cl.Put(ctx, "bench-key", []byte("bench-value-payload-64-bytes-0123456789abcdef0123456789abcdef")); err != nil {
		cancel()
		return Result{}, err
	}
	cancel()
	time.Sleep(80 * time.Millisecond)

	totalOps := conc * opsPerWorker
	lats := make([]time.Duration, totalOps)
	payload := []byte("value-payload-0123456789abcdef0123456789abcdef0123456789abcdef")

	var (
		wg       sync.WaitGroup
		firstErr error
		errMu    sync.Mutex
	)
	start := time.Now()
	for w := range conc {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			base := worker * opsPerWorker
			for i := range opsPerWorker {
				opStart := time.Now()
				opCtx, opCancel := context.WithTimeout(context.Background(), 10*time.Second)
				var opErr error
				switch workload {
				case "put":
					opErr = cl.Put(opCtx, fmt.Sprintf("k-%d-%d", worker, i), payload)
				case "get_readindex", "get_lease":
					_, _, opErr = cl.Get(opCtx, "bench-key")
				}
				opCancel()
				lats[base+i] = time.Since(opStart)
				if opErr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = opErr
					}
					errMu.Unlock()
					return
				}
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if firstErr != nil {
		return Result{}, firstErr
	}

	slices.Sort(lats)
	p50 := lats[len(lats)/2]
	p99 := lats[int(float64(len(lats)-1)*0.99)]
	return Result{
		ClusterSize: clusterSize,
		Workload:    workload,
		Concurrency: conc,
		Ops:         totalOps,
		Elapsed:     elapsed,
		Throughput:  float64(totalOps) / elapsed.Seconds(),
		P50:         p50,
		P99:         p99,
	}, nil
}

func main() {
	csvOut := flag.String("csv", "", "optional path to write CSV results")
	syncWAL := flag.Bool("sync", true, "enable WAL fsync")
	mvcc := flag.Bool("mvcc", false, "run MVCC transaction, historical-read, and compaction benchmarks")
	pipelining := flag.Bool("pipelining", false, "compare replication pipelining OFF vs ON across LAN, slow-follower, and WAN scenarios")
	pipeRepeats := flag.Int("repeats", 3, "pipelining benchmark: repeats per configuration")
	pipeOps := flag.Int("ops-per-client", 100, "pipelining benchmark: operations per client per run")
	pipeOnly := flag.String("only", "", "pipelining benchmark: only run configs whose scenario/nodes/workload/clients contains this substring")
	flag.Parse()
	if *pipelining {
		runPipeliningMain(*csvOut, *pipeRepeats, *pipeOps, *pipeOnly)
		return
	}
	if *mvcc {
		runMVCCMain(*csvOut, *syncWAL)
		return
	}

	fmt.Printf("quorumkv benchmark harness (%s/%s, %d CPUs, %s, fsync=%v)\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version(), *syncWAL)

	clusterSizes := []int{3, 5}
	putConcs := []struct{ conc, perWorker int }{
		{1, 100},
		{8, 100},
		{32, 100},
		{64, 100},
	}
	readConcs := []struct{ conc, perWorker int }{
		{1, 200},
		{8, 250},
		{32, 250},
	}

	var results []Result
	for _, n := range clusterSizes {
		for _, tc := range putConcs {
			r, err := runWorkload(n, "put", tc.conc, tc.perWorker, false, *syncWAL)
			if err != nil {
				fmt.Fprintf(os.Stderr, "bench error (%d-node put conc=%d): %v\n", n, tc.conc, err)
				os.Exit(1)
			}
			results = append(results, r)
			fmt.Printf("%d-node %-13s conc=%2d ops=%4d | %8.0f ops/sec | p50=%8v p99=%8v\n",
				r.ClusterSize, r.Workload, r.Concurrency, r.Ops, r.Throughput, r.P50.Round(time.Microsecond), r.P99.Round(time.Microsecond))
		}
		for _, tc := range readConcs {
			r, err := runWorkload(n, "get_readindex", tc.conc, tc.perWorker, false, *syncWAL)
			if err != nil {
				fmt.Fprintf(os.Stderr, "bench error (%d-node readindex conc=%d): %v\n", n, tc.conc, err)
				os.Exit(1)
			}
			results = append(results, r)
			fmt.Printf("%d-node %-13s conc=%2d ops=%4d | %8.0f ops/sec | p50=%8v p99=%8v\n",
				r.ClusterSize, r.Workload, r.Concurrency, r.Ops, r.Throughput, r.P50.Round(time.Microsecond), r.P99.Round(time.Microsecond))
		}
		for _, tc := range readConcs {
			r, err := runWorkload(n, "get_lease", tc.conc, tc.perWorker, true, *syncWAL)
			if err != nil {
				fmt.Fprintf(os.Stderr, "bench error (%d-node lease conc=%d): %v\n", n, tc.conc, err)
				os.Exit(1)
			}
			results = append(results, r)
			fmt.Printf("%d-node %-13s conc=%2d ops=%4d | %8.0f ops/sec | p50=%8v p99=%8v\n",
				r.ClusterSize, r.Workload, r.Concurrency, r.Ops, r.Throughput, r.P50.Round(time.Microsecond), r.P99.Round(time.Microsecond))
		}
	}

	if *csvOut != "" {
		f, err := os.Create(*csvOut)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create csv: %v\n", err)
			os.Exit(1)
		}
		w := csv.NewWriter(f)
		_ = w.Write([]string{"cluster_nodes", "workload", "concurrency", "ops", "throughput_ops_sec", "p50_ms", "p99_ms"})
		for _, r := range results {
			_ = w.Write([]string{
				strconv.Itoa(r.ClusterSize),
				r.Workload,
				strconv.Itoa(r.Concurrency),
				strconv.Itoa(r.Ops),
				fmt.Sprintf("%.1f", r.Throughput),
				fmt.Sprintf("%.3f", float64(r.P50.Microseconds())/1000.0),
				fmt.Sprintf("%.3f", float64(r.P99.Microseconds())/1000.0),
			})
		}
		w.Flush()
		_ = f.Close()
	}
}
