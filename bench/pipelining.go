package main

// Pipelining benchmark: compares replication pipelining OFF (MaxInflightMsgs=1)
// vs ON (Raft default, 256 in-flight AppendEntries per follower) on the same
// commit, using real quorumkv processes wired through the per-link TCP proxy.

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/jepsen"
)

type pipeRow struct {
	Scenario   string
	Nodes      int
	Workload   string
	Clients    int
	Pipelining string
	Repeat     int
	Ops        int
	Errors     int
	Elapsed    time.Duration
	Throughput float64
	P50        time.Duration
	P99        time.Duration
}

type pipeScenario struct {
	name      string
	slowDelay time.Duration // one-way delay on both links between leader and one follower
	wanDelay  time.Duration // one-way base delay on every inter-node link
	wanJitter time.Duration // uniform extra delay in [0, wanJitter)
}

func buildBenchBinary(outDir string) (string, error) {
	bin := filepath.Join(outDir, "quorumkv")
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/quorumkv")
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("go build ./cmd/quorumkv: %w: %s", err, out)
	}
	return bin, nil
}

func applyScenario(c *jepsen.Cluster, sc pipeScenario, leader uint64) error {
	ids := c.NodeIDs
	switch {
	case sc.wanDelay > 0 || sc.wanJitter > 0:
		for _, a := range ids {
			for _, b := range ids {
				if a != b {
					c.Proxy.SetLinkDelay(a, b, sc.wanDelay, sc.wanJitter)
				}
			}
		}
	case sc.slowDelay > 0:
		var slow uint64
		for _, id := range ids {
			if id != leader {
				slow = id
				break
			}
		}
		c.Proxy.SetLinkDelay(leader, slow, sc.slowDelay, 0)
		c.Proxy.SetLinkDelay(slow, leader, sc.slowDelay, 0)
	}
	return nil
}

func runPipeOnce(bin string, sc pipeScenario, nodes int, workload string, clients, opsPerClient int, pipelining string, repeat int) (pipeRow, error) {
	tmp, err := os.MkdirTemp("", "quorumkv-pipebench-*")
	if err != nil {
		return pipeRow{}, err
	}
	defer os.RemoveAll(tmp)

	var extra []string
	extra = append(extra, "--snapshot-threshold=1000000")
	if pipelining == "off" {
		extra = append(extra, "--max-inflight-msgs=1")
	}
	c, err := jepsen.StartClusterWithArgs(bin, tmp, nodes, false, extra)
	if err != nil {
		return pipeRow{}, err
	}
	defer c.Stop()

	leader, err := c.WaitLeader(15 * time.Second)
	if err != nil {
		return pipeRow{}, err
	}
	if err := applyScenario(c, sc, leader); err != nil {
		return pipeRow{}, err
	}

	cl, err := client.New(c.DirectAddrs())
	if err != nil {
		return pipeRow{}, err
	}
	defer cl.Close()

	// Warm-up: let the leader settle and, under delay, let links carry traffic.
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := cl.Put(ctx, fmt.Sprintf("warm-%d", i), []byte("warmup"))
		cancel()
		if err != nil {
			return pipeRow{}, fmt.Errorf("warmup: %w", err)
		}
	}
	// Re-check leadership; if it moved, re-apply the slow-follower links relative to the new leader.
	if l2, err := c.WaitLeader(10 * time.Second); err == nil && l2 != leader {
		leader = l2
		c.Proxy.Heal()
		_ = applyScenario(c, sc, leader)
	}

	payload := "value-payload-0123456789abcdef0123456789abcdef0123456789abcdef"
	total := clients * opsPerClient
	lats := make([]time.Duration, total)
	errs := make([]int, clients)
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < clients; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < opsPerClient; i++ {
				t0 := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				var opErr error
				switch workload {
				case "put":
					opErr = cl.Put(ctx, fmt.Sprintf("k-%d-%d-%d", repeat, w, i), []byte(payload))
				case "txn2":
					_, opErr = cl.Txn(ctx).Then(
						client.OpPut(fmt.Sprintf("t-%d-%d-%d-a", repeat, w, i), payload),
						client.OpPut(fmt.Sprintf("t-%d-%d-%d-b", repeat, w, i), payload),
					).Commit()
				}
				cancel()
				lats[w*opsPerClient+i] = time.Since(t0)
				if opErr != nil {
					errs[w]++
				}
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	nErr := 0
	for _, e := range errs {
		nErr += e
	}
	slices.Sort(lats)
	return pipeRow{
		Scenario: sc.name, Nodes: nodes, Workload: workload, Clients: clients,
		Pipelining: pipelining, Repeat: repeat, Ops: total, Errors: nErr, Elapsed: elapsed,
		Throughput: float64(total-nErr) / elapsed.Seconds(),
		P50:        lats[len(lats)/2],
		P99:        lats[int(float64(len(lats)-1)*0.99)],
	}, nil
}

func runPipeliningMain(csvOut string, repeats, opsPerClient int, only string) {
	fmt.Printf("quorumkv pipelining benchmark (%s/%s, %d CPUs, %s, fsync=true, multi-process + per-link proxy)\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	binDir, err := os.MkdirTemp("", "quorumkv-pipebench-bin-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer os.RemoveAll(binDir)
	bin, err := buildBenchBinary(binDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	scenarios := []pipeScenario{
		{name: "lan"},
		{name: "slow_follower_50ms", slowDelay: 50 * time.Millisecond},
		{name: "wan_20ms_jitter5ms", wanDelay: 20 * time.Millisecond, wanJitter: 5 * time.Millisecond},
	}
	type job struct {
		sc       pipeScenario
		nodes    int
		workload string
		clients  int
	}
	var jobs []job
	for _, sc := range scenarios {
		for _, n := range []int{3, 5} {
			for _, cl := range []int{1, 8, 32, 64} {
				jobs = append(jobs, job{sc, n, "put", cl})
			}
			jobs = append(jobs, job{sc, n, "txn2", 32})
		}
	}

	var rows []pipeRow
	for _, j := range jobs {
		if only != "" && !strings.Contains(j.sc.name+"/"+strconv.Itoa(j.nodes)+"/"+j.workload+"/"+strconv.Itoa(j.clients), only) {
			continue
		}
		// Interleave repeats and alternate which mode runs first to spread
		// shared-host noise evenly across OFF and ON.
		for r := 1; r <= repeats; r++ {
			modes := []string{"off", "on"}
			if r%2 == 0 {
				modes = []string{"on", "off"}
			}
			for _, m := range modes {
				row, err := runPipeOnce(bin, j.sc, j.nodes, j.workload, j.clients, opsPerClient, m, r)
				if err != nil {
					fmt.Fprintf(os.Stderr, "pipelining bench error (%s nodes=%d %s clients=%d %s rep=%d): %v\n",
						j.sc.name, j.nodes, j.workload, j.clients, m, r, err)
					os.Exit(1)
				}
				rows = append(rows, row)
				fmt.Printf("%-20s nodes=%d %-4s clients=%2d pipe=%-3s rep=%d ops=%4d errs=%d | %8.1f ops/s | p50=%9v p99=%9v\n",
					row.Scenario, row.Nodes, row.Workload, row.Clients, row.Pipelining, row.Repeat, row.Ops, row.Errors,
					row.Throughput, row.P50.Round(time.Microsecond), row.P99.Round(time.Microsecond))
			}
		}
	}

	if csvOut != "" {
		f, err := os.Create(csvOut)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		w := csv.NewWriter(f)
		_ = w.Write([]string{"scenario", "nodes", "workload", "clients", "pipelining", "repeat", "ops", "errors", "elapsed_s", "throughput_ops_sec", "p50_ms", "p99_ms"})
		for _, r := range rows {
			_ = w.Write([]string{
				r.Scenario, strconv.Itoa(r.Nodes), r.Workload, strconv.Itoa(r.Clients), r.Pipelining, strconv.Itoa(r.Repeat),
				strconv.Itoa(r.Ops), strconv.Itoa(r.Errors), fmt.Sprintf("%.3f", r.Elapsed.Seconds()),
				fmt.Sprintf("%.1f", r.Throughput),
				fmt.Sprintf("%.3f", float64(r.P50.Microseconds())/1000),
				fmt.Sprintf("%.3f", float64(r.P99.Microseconds())/1000),
			})
		}
		w.Flush()
		_ = f.Close()
	}
}
